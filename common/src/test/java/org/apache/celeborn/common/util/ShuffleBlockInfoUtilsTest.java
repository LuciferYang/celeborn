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

  @Test(timeout = 4000)
  public void testFullReadWithMaxValueEndIndexTerminatesPromptly() {
    // Spark passes Integer.MAX_VALUE as endMapIndex for non-range reads; the sibling
    // getChunkOffsetsFromShuffleBlockInfos clamps it to maxMapId+1, this method must too.
    // Five 100-byte blocks and a chunk size that fires no boundary keep the expected
    // result identical to an explicit full range: one trailing component of 500 bytes.
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();
    for (int i = 0; i < 5; i++) {
      indexMap.put(i, Arrays.asList(new ShuffleBlockInfo(i * 100L, 100L)));
      byte[] data = new byte[100];
      Arrays.fill(data, (byte) i);
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, Integer.MAX_VALUE, indexMap, sortedByteBuf, targetByteBuf, 1000L);

    Assert.assertEquals(
        "Full read should yield a single trailing component", 1, targetByteBuf.numComponents());
    Assert.assertEquals(
        "Full read should cover all five blocks", 500L, targetByteBuf.component(0).capacity());
  }

  @Test
  public void testFullReadWithMaxValueOnNonContiguousMapIdsClampsToMaxKeyPlusOne() {
    // mapIds {0, 7, 1000} with 100-byte blocks at sorted offsets 0/100/200; a clamp
    // based on indexMap.size() or anything but maxKey+1 would drop blocks here
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();
    int[] sortedOffsets = {0, 100, 200};
    int position = 0;
    for (int mapId : new int[] {0, 7, 1000}) {
      indexMap.put(mapId, Arrays.asList(new ShuffleBlockInfo(sortedOffsets[position], 100L)));
      byte[] data = new byte[100];
      Arrays.fill(data, (byte) mapId);
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
      position++;
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, Integer.MAX_VALUE, indexMap, sortedByteBuf, targetByteBuf, 1000L);

    Assert.assertEquals(
        "Full read should yield a single trailing component", 1, targetByteBuf.numComponents());
    Assert.assertEquals(
        "Full read should cover all three blocks", 300L, targetByteBuf.component(0).capacity());
    for (int j = 0; j < 3; j++) {
      int mapId = new int[] {0, 7, 1000}[j];
      Assert.assertEquals(
          "Component should contain mapId " + mapId + "'s bytes",
          (byte) mapId,
          targetByteBuf.component(0).getByte(j * 100));
    }
  }

  @Test
  public void testFullReadWithMaxValueFromNonZeroStartIndex() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();
    int[] sortedOffsets = {0, 100, 200};
    int position = 0;
    for (int mapId : new int[] {0, 7, 1000}) {
      indexMap.put(mapId, Arrays.asList(new ShuffleBlockInfo(sortedOffsets[position], 100L)));
      byte[] data = new byte[100];
      Arrays.fill(data, (byte) mapId);
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
      position++;
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        7, Integer.MAX_VALUE, indexMap, sortedByteBuf, targetByteBuf, 1000L);

    Assert.assertEquals(
        "Range from mapId 7 should yield a single trailing component",
        1,
        targetByteBuf.numComponents());
    Assert.assertEquals(
        "Range from mapId 7 should cover mapIds 7 and 1000",
        200L,
        targetByteBuf.component(0).capacity());
    Assert.assertEquals(
        "Component should start at mapId 7's bytes",
        (byte) 7,
        targetByteBuf.component(0).getByte(0));
  }

  @Test
  public void testFullReadWithMaxValueOnEmptyIndexMapYieldsNoComponents() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    // unlike getChunkOffsetsFromShuffleBlockInfos, which throws NoSuchElementException
    // on an empty indexMap for a non-range read, this method must return empty
    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, Integer.MAX_VALUE, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(0, targetByteBuf.numComponents());
  }
}
