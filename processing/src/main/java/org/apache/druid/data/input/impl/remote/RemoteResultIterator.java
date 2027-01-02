/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.data.input.impl.remote;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.frame.Frame;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

/**
 * Streams the rows or frames of one source result.
 * Transient failures are retried only before the first one is returned, since those already handed to the caller cannot
 * be taken back.
 */
class RemoteResultIterator<T> implements CloseableIterator<T>
{
  /**
   * Explains the usual cause of a result that ends early: the source stops a query at its query timeout.
   */
  static final String TRUNCATED_HINT =
      "; the source may have reached its query timeout, so set a longer timeout in the query context or use splitDuration";

  private static final Logger LOG = new Logger(RemoteResultIterator.class);

  /**
   * Unit of the retry delay: retry n waits this times 2^n, up to 10 seconds.
   * Tests set it to zero.
   */
  @VisibleForTesting
  static volatile long retryBackoffMillis = 250;

  private final RemoteInputSource source;
  private final RemoteConnection connection;
  private final ObjectMapper mapper;
  private final ReaderFactory<T> readerFactory;
  private final RemoteHttpClient httpClient;
  @Nullable
  private RemoteHttpClient.Response response;
  @Nullable
  private RemoteResultReader<T> reader;
  @Nullable
  private String sqlQueryId;
  private boolean sourceRunning;
  @Nullable
  private T nextItem;
  private int attempts;
  private long itemsReturned;
  private boolean done;
  private boolean closed;

  private RemoteResultIterator(
      final RemoteInputSource source,
      final ObjectMapper mapper,
      final ReaderFactory<T> readerFactory
  )
  {
    this.source = source;
    this.readerFactory = readerFactory;
    this.connection = source.getConnection();
    this.mapper = mapper;
    this.httpClient = connection.createClient(connection.getReadTimeout());
  }

  /**
   * Returns the rows of a result in the {@code json} transfer format, with a value for each planned column.
   */
  static RemoteResultIterator<Map<String, Object>> rows(
      final RemoteInputSource source,
      final ObjectMapper mapper,
      @Nullable final InputStats inputStats
  )
  {
    checkTransferFormat(source, RemoteInputSource.TRANSFER_FORMAT_JSON);
    final RowSignature signature = Preconditions.checkNotNull(source.getSignature(), "signature");
    return new RemoteResultIterator<>(
        source,
        mapper,
        body -> new RemoteJsonReader(body, mapper, signature, source.getTimestampColumns(), inputStats)
    );
  }

  /**
   * Returns the frames of a result in the {@code frames} transfer format, which have the planned signature.
   */
  static RemoteResultIterator<Frame> frames(final RemoteInputSource source, final ObjectMapper mapper)
  {
    checkTransferFormat(source, RemoteInputSource.TRANSFER_FORMAT_FRAMES);
    final RowSignature signature = Preconditions.checkNotNull(source.getSignature(), "signature");
    return new RemoteResultIterator<>(source, mapper, body -> new RemoteFrameReader(body, mapper, signature));
  }

  private static void checkTransferFormat(final RemoteInputSource source, final String transferFormat)
  {
    Preconditions.checkArgument(
        transferFormat.equals(source.getTransferFormat()),
        "Expected transferFormat[%s], got[%s]",
        transferFormat,
        source.getTransferFormat()
    );
  }

  @Override
  public boolean hasNext()
  {
    if (closed || done) {
      return false;
    }
    if (nextItem != null) {
      return true;
    }
    while (true) {
      try {
        if (reader == null) {
          open();
        }
        nextItem = reader.next();
        if (nextItem == null) {
          done = true;
          closeResponse(true);
          return false;
        }
        return true;
      }
      catch (IOException e) {
        closeResponse(false);
        if (itemsReturned > 0 || !isRetryable(e) || attempts > connection.getMaxRetries()) {
          close();
          throw readFailure(e);
        }
        LOG.noStackTrace().warn(
            e,
            "Retrying remote Druid read of datasource[%s], range[%s]",
            source.getDataSource(),
            source.getRange()
        );
        backoff();
      }
    }
  }

  @Override
  public T next()
  {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    final T item = nextItem;
    nextItem = null;
    itemsReturned++;
    return item;
  }

  @Override
  public void close()
  {
    if (!closed) {
      closed = true;
      closeResponse(done);
      httpClient.close();
    }
  }

  private void open() throws IOException
  {
    checkInterrupted();
    attempts++;
    sqlQueryId = UUID.randomUUID().toString();
    final URI endpoint = sqlEndpoint();
    final byte[] request = mapper.writeValueAsBytes(source.makeRequest(sqlQueryId));

    // The source may start the query even if its response never arrives, so it is canceled unless it was rejected.
    sourceRunning = true;
    try {
      response = httpClient.execute(endpoint, "POST", request);
    }
    catch (RemoteHttpClient.NotSentException e) {
      sourceRunning = false;
      throw e;
    }
    if (response.status() != 200) {
      sourceRunning = false;
      throw new RemoteStatusException(
          endpoint,
          response.status(),
          RemoteStatusException.readMessage(response.body(), mapper)
      );
    }
    reader = readerFactory.create(response.body());
  }

  /**
   * Makes the reader of a response, which reads its header.
   */
  @FunctionalInterface
  private interface ReaderFactory<T>
  {
    RemoteResultReader<T> create(InputStream body) throws IOException;
  }

  private void closeResponse(final boolean complete)
  {
    if (reader != null) {
      reader.close();
      reader = null;
    }
    if (response != null) {
      response.close();
      response = null;
    }
    if (!complete && sourceRunning) {
      cancel(sqlQueryId);
    }
    sourceRunning = false;
  }

  private void cancel(final String queryId)
  {
    // Closing the connection also stops the source from streaming more results.
    connection.cancel(sqlEndpoint(), queryId);
  }

  private void backoff()
  {
    try {
      Thread.sleep(Math.min(10_000L, retryBackoffMillis << Math.min(attempts, 5)));
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      close();
      throw new UncheckedIOException(new InterruptedIOException("Remote Druid read interrupted"));
    }
  }

  private URI sqlEndpoint()
  {
    return URI.create(connection.getEndpoint() + "/sql");
  }

  private static boolean isRetryable(final IOException e)
  {
    if (e instanceof RemoteNonRetryableException
        || e instanceof RemoteSchemaException
        || e instanceof RemoteHttpClient.ConfigurationException
        || e instanceof JsonProcessingException
        || e instanceof InterruptedIOException) {
      return false;
    }
    if (e instanceof RemoteStatusException status) {
      return status.isRetryable();
    }
    return !Thread.currentThread().isInterrupted();
  }

  /**
   * Reports a read failure that the query must change to fix, such as rejected credentials or invalid source SQL, as
   * invalid input, and a corrupt result as a runtime failure, so that neither is retried by relaunching the reader.
   * Other failures, such as a broken connection, are I/O errors.
   */
  private static RuntimeException readFailure(final IOException e)
  {
    if (e instanceof RemoteSchemaException || (e instanceof RemoteStatusException status && status.isUserError())) {
      return InvalidInput.exception(e, "Remote Druid read failed: %s", e.getMessage());
    }
    if (e instanceof RemoteNonRetryableException || e instanceof JsonProcessingException) {
      return DruidException.forPersona(DruidException.Persona.USER)
                           .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                           .build(e, "Remote Druid read failed: %s", e.getMessage());
    }
    return new UncheckedIOException(e);
  }

  static void checkInterrupted() throws InterruptedIOException
  {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("Remote Druid read interrupted");
    }
  }
}
