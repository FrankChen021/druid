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

package org.apache.druid.data.input;

import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongList;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.parsers.CloseableIterator;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Iterates over the lines of a {@link TextReader},
 * while the threads of a {@link HelperThreadPool} parse the lines that come next.
 * <p>
 * All methods must be called by one thread at a time, which can be a different one for each call.
 * This calling thread reads the lines, and takes their rows in the original order.
 * If a helper cannot parse a line, the calling thread parses that line again, so that it gets the exception.
 * If the helpers are busy, the calling thread parses the lines itself.
 * <p>
 * The first lines are not read ahead, so nothing changes for small files, or if only the first rows are needed.
 */
class TextReadAhead<T> implements CloseableIterator<T>
{
  /**
   * Helpers parse chunks of up to this many lines.
   */
  static final int MAX_CHUNK_LINES = 500;

  /**
   * A chunk ends with the line that reaches this size, in bytes or in characters, depending on the type of the lines.
   * Rows can take much more memory than their lines, for example 50 times as much if a CSV file has many empty columns.
   */
  static final int MAX_CHUNK_SIZE = 64 * 1024;

  private final TextReader<T> reader;
  private final CloseableIterator<T> lines;
  private final HelperThreadPool helpers;
  private final Supplier<TextReader<T>> createReader;
  private final ReadAheadInputStats inputStats;

  /**
   * One chunk for the calling thread, and two for each helper, so that a helper finds the next one when it is done.
   * Together with {@link #MAX_CHUNK_SIZE}, this limits the memory for lines and rows that are read ahead.
   * With 4 helpers there are up to 9 chunks for each file that is being read.
   * That is at most 640 KB of text plus the last line, and usually at most about 30 MB for its rows.
   */
  private final int maxChunks;

  private int numFirstLines;
  private long sizeOfFirstLines;
  private boolean isReadingAhead;

  /**
   * The chunk that the calling thread is at, and the ones after it.
   */
  private final Deque<Chunk> chunks = new ArrayDeque<>();
  private long sizeOfChunks;

  /**
   * Thrown when the calling thread gets to the line that could not be read, or for which no reader could be created.
   */
  @Nullable
  private RuntimeException readFailure;

  /**
   * Rows of the line that {@link #next} returned last, null if it was not parsed ahead.
   */
  @Nullable
  private List<InputRow> rows;

  private final Deque<TextReader<T>> idleReaders = new ArrayDeque<>();

  /**
   * Reader of the chunk before the current one.
   * Rows can use their reader when they are evaluated, and the calling thread may still have the last row of that chunk.
   */
  @Nullable
  private TextReader<T> previousReader;

  private volatile boolean isClosed;

  /**
   * @param reader       parses lines on the calling thread
   * @param lines        the lines after the header
   * @param createReader creates the readers for the chunks, which must be able to parse the same lines
   * @param inputStats   counts the bytes that are read from {@code lines}
   */
  TextReadAhead(
      final TextReader<T> reader,
      final CloseableIterator<T> lines,
      final HelperThreadPool helpers,
      final Supplier<TextReader<T>> createReader,
      final ReadAheadInputStats inputStats
  )
  {
    this.reader = reader;
    this.lines = lines;
    this.helpers = helpers;
    this.createReader = createReader;
    this.inputStats = inputStats;
    this.maxChunks = 1 + 2 * helpers.getNumThreads();
  }

  @Override
  public boolean hasNext()
  {
    if (!isReadingAhead) {
      return lines.hasNext();
    }
    if (!chunks.isEmpty()) {
      if (chunks.element().hasNext()) {
        return true;
      }
      removeFirstChunk();
    }
    readChunks();
    if (!chunks.isEmpty()) {
      waitForFirstChunk();
      return true;
    }
    inputStats.countBytesReadAhead(inputStats.takeBytesReadAhead());
    if (readFailure != null) {
      // Try to read again if there is another call, like the iterator over the lines does.
      final RuntimeException e = readFailure;
      readFailure = null;
      throw e;
    }
    return false;
  }

  @Override
  public T next()
  {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    if (isReadingAhead) {
      return chunks.element().next();
    }
    final T line = lines.next();
    numFirstLines++;
    sizeOfFirstLines += getSize(line);
    if (isChunkFull(numFirstLines, sizeOfFirstLines)) {
      isReadingAhead = true;
      inputStats.startReadingAhead();
    }
    return line;
  }

  /**
   * Returns the rows of the line that {@link #next} returned last.
   */
  List<InputRow> parse(final T line) throws IOException
  {
    return rows == null ? reader.parseInputRows(line) : rows;
  }

  /**
   * Stops the helpers and waits for them. Drops everything that was read ahead.
   */
  @Override
  public void close() throws IOException
  {
    isClosed = true;
    chunks.forEach(chunk -> chunk.task.cancel());
    chunks.clear();
    lines.close();
  }

  private static boolean isChunkFull(final int numLines, final long size)
  {
    return numLines >= MAX_CHUNK_LINES || size >= MAX_CHUNK_SIZE;
  }

  private static int getSize(final Object line)
  {
    return line instanceof byte[] ? ((byte[]) line).length : line.toString().length();
  }

  private void removeFirstChunk()
  {
    final Chunk chunk = chunks.remove();
    sizeOfChunks -= chunk.size;
    if (previousReader != null) {
      idleReaders.add(previousReader);
    }
    previousReader = chunk.reader;
  }

  private void readChunks()
  {
    while (readFailure == null && chunks.size() < maxChunks && sizeOfChunks < (long) maxChunks * MAX_CHUNK_SIZE) {
      final Chunk chunk = new Chunk();
      try {
        if (lines.hasNext()) {
          // First, so that no line is lost if this fails.
          chunk.reader = idleReaders.isEmpty() ? createReader.get() : idleReaders.remove();
        }
        while (!isChunkFull(chunk.lines.size(), chunk.size) && lines.hasNext()) {
          chunk.add(lines.next(), inputStats.takeBytesReadAhead());
        }
      }
      catch (RuntimeException e) {
        readFailure = e;
      }
      if (chunk.lines.isEmpty()) {
        return;
      }
      chunk.parseAhead();
      chunks.add(chunk);
      sizeOfChunks += chunk.size;
    }
  }

  private void waitForFirstChunk()
  {
    final Chunk firstChunk = chunks.element();
    // Instead of only waiting for a helper, parse the chunks that no helper has started.
    for (final Chunk chunk : chunks) {
      if (firstChunk.isParsed) {
        break;
      }
      chunk.parseIfNotStarted();
    }
    firstChunk.task.cancel();
  }

  /**
   * Consecutive lines that one thread parses.
   */
  private class Chunk
  {
    private final List<T> lines = new ArrayList<>();

    /**
     * Number of bytes that were read to get each line.
     */
    private final LongList bytes = new LongArrayList();
    private long size;

    /**
     * Belongs to this chunk until the calling thread is done with the rows.
     */
    private TextReader<T> reader;
    private HelperThreadPool.Task<Void> task;
    private final AtomicBoolean isStarted = new AtomicBoolean();
    private volatile boolean isParsed;

    /**
     * Rows of each line, null for a line that could not be parsed.
     */
    private List<List<InputRow>> rowsOfLines;

    /**
     * Number of lines that the calling thread has taken.
     */
    private int position;

    private void add(final T line, final long bytesOfLine)
    {
      lines.add(line);
      bytes.add(bytesOfLine);
      size += getSize(line);
    }

    private void parseAhead()
    {
      rowsOfLines = new ArrayList<>(lines.size());
      task = helpers.submit(() -> {
        parseIfNotStarted();
        return null;
      });
    }

    /**
     * Called by a helper and by the calling thread. The first one parses the chunk.
     */
    private void parseIfNotStarted()
    {
      if (!isStarted.compareAndSet(false, true)) {
        return;
      }
      for (final T line : lines) {
        if (isClosed) {
          break;
        }
        List<InputRow> rowsOfLine;
        try {
          rowsOfLine = reader.parseInputRows(line);
        }
        catch (Throwable t) {
          rowsOfLine = null;
        }
        rowsOfLines.add(rowsOfLine);
      }
      isParsed = true;
    }

    private boolean hasNext()
    {
      return position < lines.size();
    }

    private T next()
    {
      final T line = lines.get(position);
      inputStats.countBytesReadAhead(bytes.getLong(position));
      rows = rowsOfLines.get(position);
      position++;
      return line;
    }
  }
}
