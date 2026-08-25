/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.common.util;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.celeborn.common.util.ShuffleBlockInfoUtils.ShuffleBlockInfo;

public class ShuffleBlockInfoUtilsTest {
  private CompositeByteBuf sortedByteBuf;
  private CompositeByteBuf targetByteBuf;
  private long shuffleChunkSize;

  @Before
  public void setUp() {
    sortedByteBuf = Unpooled.compositeBuffer();
    targetByteBuf = Unpooled.compositeBuffer();
    shuffleChunkSize = 100L;
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase1() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 30)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase2() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 50)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase3() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 51)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase4() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(
        0,
        Arrays.asList(
            new ShuffleBlockInfo(0, 50),
            new ShuffleBlockInfo(50, 51),
            new ShuffleBlockInfo(101, 49),
            new ShuffleBlockInfo(150, 51)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 2, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceWithEmptyMap() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 0, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertTrue(
        "Target buffer should remain empty with an empty indexMap",
        targetByteBuf.numComponents() == 0);
  }

  @Test
  public void testSliceMatchesChunkOffsetsForChunksAfterTheFirst() {
    // 12 mapIds, one 100-byte block each; chunk size 200 fires a boundary every three
    // blocks (300 > 200) while two blocks accumulate to exactly 200, so the strict
    // inequality is pinned mid-stream; chunks after the first start at a non-zero offset.
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();
    for (int i = 0; i < 12; i++) {
      indexMap.put(i, Arrays.asList(new ShuffleBlockInfo(i * 100L, 100L)));
      byte[] data = new byte[100];
      Arrays.fill(data, (byte) i);
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 12, indexMap, sortedByteBuf, targetByteBuf, 200L);

    List<Long> chunkOffsets =
        ShuffleBlockInfoUtils.getChunkOffsetsFromShuffleBlockInfos(0, 12, 200L, indexMap, true);
    Assert.assertEquals(
        "Chunk offsets should contain a boundary every three blocks",
        Arrays.asList(0L, 300L, 600L, 900L, 1200L),
        chunkOffsets);
    Assert.assertEquals(
        "Number of sliced components should be one less than the number of chunk offsets",
        chunkOffsets.size() - 1,
        targetByteBuf.numComponents());
    for (int i = 0; i < targetByteBuf.numComponents(); i++) {
      Assert.assertEquals(
          "Component " + i + " should match the advertised chunk size",
          chunkOffsets.get(i + 1) - chunkOffsets.get(i),
          targetByteBuf.component(i).capacity());
      // each block is filled with its mapId and every chunk spans three blocks,
      // so component i must serve the blocks of mapIds 3i..3i+2 (first byte of each)
      for (int j = 0; j < 3; j++) {
        Assert.assertEquals(
            "Component " + i + " should contain block " + (3 * i + j) + "'s bytes",
            (byte) (3 * i + j),
            targetByteBuf.component(i).getByte(j * 100));
      }
    }
  }
}
