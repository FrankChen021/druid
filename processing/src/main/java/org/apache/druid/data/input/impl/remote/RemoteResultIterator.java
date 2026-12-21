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
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

/**
 * Streams one source result. Transient failures are retried only before the first row is returned, since rows
 * already handed to the caller cannot be taken back.
 */
class RemoteResultIterator implements CloseableIterator<Map<String, Object>>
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
  private final RowSignature signature;
  @Nullable
  private final InputStats inputStats;
  private final RemoteHttpClient httpClient;
  @Nullable
  private RemoteHttpClient.Response response;
  @Nullable
  private RemoteResultReader reader;
  @Nullable
  private String sqlQueryId;
  private boolean sourceRunning;
  @Nullable
  private Map<String, Object> nextRow;
  private int attempts;
  private long rowsReturned;
  private boolean done;
  private boolean closed;

  RemoteResultIterator(
      final RemoteInputSource source,
      final ObjectMapper mapper,
      @Nullable final InputStats inputStats
  )
  {
    this.source = source;
    this.connection = source.getConnection();
    this.mapper = mapper;
    this.signature = Preconditions.checkNotNull(source.getSignature(), "signature");
    this.inputStats = inputStats;
    this.httpClient = connection.createClient(connection.getReadTimeout());
  }

  @Override
  public boolean hasNext()
  {
    if (closed || done) {
      return false;
    }
    if (nextRow != null) {
      return true;
    }
    while (true) {
      try {
        if (reader == null) {
          open();
        }
        nextRow = reader.nextRow();
        if (nextRow == null) {
          done = true;
          closeResponse(true);
          return false;
        }
        return true;
      }
      catch (IOException e) {
        closeResponse(false);
        if (rowsReturned > 0 || !isRetryable(e) || attempts > connection.getMaxRetries()) {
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
  public Map<String, Object> next()
  {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    final Map<String, Object> row = nextRow;
    nextRow = null;
    rowsReturned++;
    return row;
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
    final boolean frames = RemoteInputSource.TRANSFER_FORMAT_FRAMES.equals(source.getTransferFormat());
    final byte[] request = mapper.writeValueAsBytes(source.makeRequest(sqlQueryId));

    // The source may start the query even if its response never arrives, so it is canceled unless it was rejected.
    sourceRunning = true;
    try {
      // Frames are already compressed, so gzip would mostly cost CPU time on both sides.
      response = frames
                 ? httpClient.executeWithoutCompression(endpoint, "POST", request)
                 : httpClient.execute(endpoint, "POST", request);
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
    reader = frames
             ? new RemoteFrameReader(response.body(), mapper, signature, inputStats)
             : new RemoteJsonReader(response.body(), mapper, signature, source.getTimestampColumns(), inputStats);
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
