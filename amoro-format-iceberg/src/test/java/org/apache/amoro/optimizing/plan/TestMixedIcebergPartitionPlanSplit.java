/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.amoro.optimizing.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.data.DataFileType;
import org.apache.amoro.data.DataTreeNode;
import org.apache.amoro.data.PrimaryKeyedFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Unit tests for the file tree splitting logic in {@link MixedIcebergPartitionPlan}.
 *
 * <p>These tests verify two bug fixes:
 *
 * <ol>
 *   <li>Bug 1: {@code splitFileTree} must propagate parent node files to existing child nodes, not
 *       just to newly created ones. Without this fix, files on a parent node are silently lost when
 *       the tree is split, leading to incorrect merge results.
 *   <li>Bug 2: {@code SplitByChangeCount} must recursively count change records in the entire
 *       subtree, not just the files directly on the current node. Without this fix, a subtree whose
 *       total change records exceed the threshold may not be split, resulting in oversized tasks.
 * </ol>
 */
@TestInstance(TestInstance.Lifecycle.PER_METHOD)
public class TestMixedIcebergPartitionPlanSplit {

  // --- Reflection helpers to access private static inner classes ---

  private static final Class<?> FILE_TREE_CLASS;
  private static final Class<?> SPLIT_IF_NO_FILE_EXISTS_CLASS;
  private static final Class<?> SPLIT_BY_CHANGE_COUNT_CLASS;

  static {
    try {
      FILE_TREE_CLASS =
          Class.forName("org.apache.amoro.optimizing.plan.MixedIcebergPartitionPlan$FileTree");
      SPLIT_IF_NO_FILE_EXISTS_CLASS =
          Class.forName(
              "org.apache.amoro.optimizing.plan.MixedIcebergPartitionPlan$SplitIfNoFileExists");
      SPLIT_BY_CHANGE_COUNT_CLASS =
          Class.forName(
              "org.apache.amoro.optimizing.plan.MixedIcebergPartitionPlan$SplitByChangeCount");
    } catch (ClassNotFoundException e) {
      throw new RuntimeException("Failed to load inner classes", e);
    }
  }

  /** Create a FileTree root node (mask=0, id=0). */
  private Object createFileTreeRoot() throws Exception {
    Method newTreeRoot = FILE_TREE_CLASS.getDeclaredMethod("newTreeRoot");
    newTreeRoot.setAccessible(true);
    return newTreeRoot.invoke(null);
  }

  /** Add a rewrite data file to the tree. */
  private void addRewriteDataFile(Object tree, DataFile file) throws Exception {
    Method method =
        FILE_TREE_CLASS.getDeclaredMethod("addRewriteDataFile", DataFile.class, List.class);
    method.setAccessible(true);
    method.invoke(tree, file, Collections.emptyList());
  }

  /** Call completeTree() on a FileTree. */
  private void completeTree(Object tree) throws Exception {
    Method method = FILE_TREE_CLASS.getDeclaredMethod("completeTree");
    method.setAccessible(true);
    method.invoke(tree);
  }

  /** Call splitFileTree on a FileTree with a predicate. */
  @SuppressWarnings("unchecked")
  private List<Object> splitFileTree(Object tree, Predicate<Object> canSplit) throws Exception {
    Method method = FILE_TREE_CLASS.getDeclaredMethod("splitFileTree", List.class, Predicate.class);
    method.setAccessible(true);
    List<Object> collector = new ArrayList<>();
    method.invoke(tree, collector, canSplit);
    return collector;
  }

  /** Collect all rewrite data files from a FileTree (recursively). */
  @SuppressWarnings("unchecked")
  private Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> collectRewriteDataFiles(
      Object tree) throws Exception {
    Method method = FILE_TREE_CLASS.getDeclaredMethod("collectRewriteDataFiles", Map.class);
    method.setAccessible(true);
    Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> collector = new HashMap<>();
    method.invoke(tree, collector);
    return collector;
  }

  /** Create a SplitIfNoFileExists predicate. */
  private Object createSplitIfNoFileExists() throws Exception {
    Constructor<?> ctor = SPLIT_IF_NO_FILE_EXISTS_CLASS.getDeclaredConstructor();
    ctor.setAccessible(true);
    return ctor.newInstance();
  }

  /** Create a SplitByChangeCount predicate with the given threshold. */
  private Object createSplitByChangeCount(long splitChangeRecords) throws Exception {
    Constructor<?> ctor = SPLIT_BY_CHANGE_COUNT_CLASS.getDeclaredConstructor(long.class);
    ctor.setAccessible(true);
    return ctor.newInstance(splitChangeRecords);
  }

  // --- Test data helpers ---

  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();

  /** Create a mock PrimaryKeyedFile with the given node, type, and record count. */
  private PrimaryKeyedFile mockPrimaryKeyedFile(
      DataTreeNode node, DataFileType fileType, long recordCount) {
    return new MockPrimaryKeyedFile(node, fileType, recordCount);
  }

  // --- Bug 1 Tests: splitFileTree must propagate files to existing children ---

  /**
   * Bug 1: When a parent node has files and SplitByChangeCount decides to split, the files must be
   * propagated to existing child nodes. Without the fix, files on the parent node are lost.
   *
   * <p>Tree structure:
   *
   * <pre>
   * Root(mask=0, file A)  ← change records exceed threshold → split
   * ├── Left(mask=1, file B)  ← left already exists, file A must be propagated
   * └── Right(mask=1, file C) ← right already exists, file A must be propagated
   * </pre>
   */
  @Test
  public void testSplitFileTree_propagatesFilesToExistingChildren() throws Exception {
    Object root = createFileTreeRoot();

    // Add file A on Root (mask=0) - a change file with 3M records
    DataTreeNode rootNode = DataTreeNode.of(0, 0);
    PrimaryKeyedFile fileA = mockPrimaryKeyedFile(rootNode, DataFileType.CHANGE_FILE, 3_000_000L);
    addRewriteDataFile(root, fileA);

    // Add file B on Left (mask=1, id=1)
    DataTreeNode leftNode = DataTreeNode.of(1, 0);
    PrimaryKeyedFile fileB = mockPrimaryKeyedFile(leftNode, DataFileType.CHANGE_FILE, 100_000L);
    addRewriteDataFile(root, fileB);

    // Add file C on Right (mask=1, id=2)
    DataTreeNode rightNode = DataTreeNode.of(1, 1);
    PrimaryKeyedFile fileC = mockPrimaryKeyedFile(rightNode, DataFileType.CHANGE_FILE, 100_000L);
    addRewriteDataFile(root, fileC);

    completeTree(root);

    // Use SplitByChangeCount with threshold 2M - Root should split because 3M > 2M
    Object splitter = createSplitByChangeCount(2_000_000L);
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);

    // Should split into at least 2 subtrees (Left and Right)
    assertTrue(subTrees.size() >= 2, "Expected at least 2 subtrees after split");

    // Collect all files from all subtrees - file A must NOT be lost
    Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> allFiles = new HashMap<>();
    for (Object subTree : subTrees) {
      allFiles.putAll(collectRewriteDataFiles(subTree));
    }
    assertTrue(
        allFiles.containsKey(fileA),
        "File A from root node must be propagated to subtrees, but it was lost!");
    assertTrue(allFiles.containsKey(fileB), "File B should be present");
    assertTrue(allFiles.containsKey(fileC), "File C should be present");
  }

  /**
   * Bug 1 (deeper tree): Files on an intermediate node must propagate to deeper existing children.
   *
   * <pre>
   * Root(mask=0, no file)
   * ├── Left(mask=1, file A) ← change records exceed threshold → split
   * │   ├── LeftLeft(mask=2, file B) ← already exists, file A must propagate
   * │   └── LeftRight(mask=2, file C) ← already exists, file A must propagate
   * └── Right(mask=1, no file)
   * </pre>
   */
  @Test
  public void testSplitFileTree_propagatesFilesInDeeperTree() throws Exception {
    Object root = createFileTreeRoot();

    // File A on Left (mask=1, id=1) - change file with 3M records
    DataTreeNode leftNode = DataTreeNode.of(1, 0);
    PrimaryKeyedFile fileA = mockPrimaryKeyedFile(leftNode, DataFileType.CHANGE_FILE, 3_000_000L);
    addRewriteDataFile(root, fileA);

    // File B on LeftLeft (mask=2, id=3)
    DataTreeNode leftLeftNode = DataTreeNode.of(3, 0);
    PrimaryKeyedFile fileB = mockPrimaryKeyedFile(leftLeftNode, DataFileType.CHANGE_FILE, 50_000L);
    addRewriteDataFile(root, fileB);

    // File C on LeftRight (mask=2, id=4)
    DataTreeNode leftRightNode = DataTreeNode.of(3, 2);
    PrimaryKeyedFile fileC = mockPrimaryKeyedFile(leftRightNode, DataFileType.CHANGE_FILE, 50_000L);
    addRewriteDataFile(root, fileC);

    completeTree(root);

    Object splitter = createSplitByChangeCount(2_000_000L);
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);

    Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> allFiles = new HashMap<>();
    for (Object subTree : subTrees) {
      allFiles.putAll(collectRewriteDataFiles(subTree));
    }
    assertTrue(
        allFiles.containsKey(fileA),
        "File A from intermediate node must be propagated to subtrees, but it was lost!");
  }

  // --- Bug 2 Tests: SplitByChangeCount must count entire subtree ---

  /**
   * Bug 2: SplitByChangeCount must count change records from the entire subtree, not just the
   * current node.
   *
   * <p>Tree structure:
   *
   * <pre>
   * Root(mask=0, no file)
   * ├── Left(mask=1, file A: 80万 change records)
   * │   ├── LeftLeft(mask=2, file B: 80万)
   * │   └── LeftRight(mask=2, file C: 80万)
   * └── Right(mask=1, file D: 80万)
   * </pre>
   *
   * <p>Left subtree total = 240万 > 200万 threshold → Left should be split. Without recursive
   * counting, Left would NOT be split (only 80万 own records < threshold).
   */
  @Test
  public void testSplitByChangeCount_countsEntireSubtree() throws Exception {
    Object root = createFileTreeRoot();

    // File A on Left (mask=1, id=1) - 800K change records
    DataTreeNode leftNode = DataTreeNode.of(1, 0);
    PrimaryKeyedFile fileA = mockPrimaryKeyedFile(leftNode, DataFileType.CHANGE_FILE, 800_000L);
    addRewriteDataFile(root, fileA);

    // File B on LeftLeft (mask=2, id=3) - 800K change records
    DataTreeNode leftLeftNode = DataTreeNode.of(3, 0);
    PrimaryKeyedFile fileB = mockPrimaryKeyedFile(leftLeftNode, DataFileType.CHANGE_FILE, 800_000L);
    addRewriteDataFile(root, fileB);

    // File C on LeftRight (mask=2, id=4) - 800K change records
    DataTreeNode leftRightNode = DataTreeNode.of(3, 2);
    PrimaryKeyedFile fileC =
        mockPrimaryKeyedFile(leftRightNode, DataFileType.CHANGE_FILE, 800_000L);
    addRewriteDataFile(root, fileC);

    // File D on Right (mask=1, id=2) - 800K change records
    DataTreeNode rightNode = DataTreeNode.of(1, 1);
    PrimaryKeyedFile fileD = mockPrimaryKeyedFile(rightNode, DataFileType.CHANGE_FILE, 800_000L);
    addRewriteDataFile(root, fileD);

    completeTree(root);

    // Threshold = 2M. Left subtree total = 800K + 800K + 800K = 2.4M > 2M → should split Left
    Object splitter = createSplitByChangeCount(2_000_000L);
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);

    // Left should have been split into LeftLeft and LeftRight because total change records
    // (2.4M) > threshold (2M). Without the fix, Left would NOT be split (only 800K own records).
    assertTrue(
        subTrees.size() >= 3,
        "Expected at least 3 subtrees (LeftLeft, LeftRight, Right) but got " + subTrees.size());

    // Verify file A is not lost (it should be propagated to LeftLeft and LeftRight)
    Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> allFiles = new HashMap<>();
    for (Object subTree : subTrees) {
      allFiles.putAll(collectRewriteDataFiles(subTree));
    }
    assertTrue(allFiles.containsKey(fileA), "File A must not be lost after splitting Left");
  }

  /**
   * Bug 2 (no false split): When subtree total change records are below threshold, the node should
   * NOT be split even if it has files.
   */
  @Test
  public void testSplitByChangeCount_doesNotSplitWhenBelowThreshold() throws Exception {
    Object root = createFileTreeRoot();

    // File A on Left (mask=1, id=1) - 100K change records
    DataTreeNode leftNode = DataTreeNode.of(1, 0);
    PrimaryKeyedFile fileA = mockPrimaryKeyedFile(leftNode, DataFileType.CHANGE_FILE, 100_000L);
    addRewriteDataFile(root, fileA);

    // File B on LeftLeft (mask=2, id=3) - 100K change records
    DataTreeNode leftLeftNode = DataTreeNode.of(3, 0);
    PrimaryKeyedFile fileB = mockPrimaryKeyedFile(leftLeftNode, DataFileType.CHANGE_FILE, 100_000L);
    addRewriteDataFile(root, fileB);

    completeTree(root);

    // Threshold = 2M. Left subtree total = 100K + 100K = 200K << 2M → should NOT split Left
    Object splitter = createSplitByChangeCount(2_000_000L);
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);

    // Root has no files → SplitIfNoFileExists returns true → Root splits into Left and Right.
    // Left has files and total change records (200K) < threshold → Left does NOT split.
    // Expected: Left subtree as a whole, containing both file A and file B.
    boolean foundLeftWithBothFiles = false;
    for (Object subTree : subTrees) {
      Map<DataFile, List<org.apache.iceberg.ContentFile<?>>> files =
          collectRewriteDataFiles(subTree);
      if (files.containsKey(fileA) && files.containsKey(fileB)) {
        foundLeftWithBothFiles = true;
        break;
      }
    }
    assertTrue(
        foundLeftWithBothFiles,
        "Left subtree should not be split - both files A and B should be in the same subtree");
  }

  // --- SplitIfNoFileExists baseline tests ---

  /** SplitIfNoFileExists should not split a leaf node. */
  @Test
  public void testSplitIfNoFileExists_leafNotSplit() throws Exception {
    Object root = createFileTreeRoot();
    Object splitter = createSplitIfNoFileExists();
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);
    assertEquals(1, subTrees.size(), "Leaf node should not be split");
  }

  /** SplitIfNoFileExists should not split a node that has files. */
  @Test
  public void testSplitIfNoFileExists_nodeWithFilesNotSplit() throws Exception {
    Object root = createFileTreeRoot();

    DataTreeNode rootNode = DataTreeNode.of(0, 0);
    PrimaryKeyedFile fileA = mockPrimaryKeyedFile(rootNode, DataFileType.BASE_FILE, 1000L);
    addRewriteDataFile(root, fileA);

    // Add a child to make it non-leaf
    DataTreeNode leftNode = DataTreeNode.of(1, 0);
    PrimaryKeyedFile fileB = mockPrimaryKeyedFile(leftNode, DataFileType.BASE_FILE, 1000L);
    addRewriteDataFile(root, fileB);

    completeTree(root);

    Object splitter = createSplitIfNoFileExists();
    @SuppressWarnings("unchecked")
    Predicate<Object> predicate = (Predicate<Object>) splitter;

    List<Object> subTrees = splitFileTree(root, predicate);
    assertEquals(1, subTrees.size(), "Node with files should not be split");
  }

  // --- Mock classes ---

  /** Minimal mock PrimaryKeyedFile for testing. Wraps a real DataFile to satisfy the interface. */
  private static class MockPrimaryKeyedFile implements PrimaryKeyedFile {
    private final DataTreeNode node;
    private final DataFileType fileType;
    private final long recordCount;
    private final DataFile delegate;

    MockPrimaryKeyedFile(DataTreeNode node, DataFileType fileType, long recordCount) {
      this.node = node;
      this.fileType = fileType;
      this.recordCount = recordCount;
      this.delegate =
          DataFiles.builder(SPEC)
              .withPath("/tmp/mock-" + node.getId() + "-" + fileType + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withRecordCount(recordCount)
              .withFileSizeInBytes(recordCount * 100)
              .withPartition(TestDataStruct.of(0))
              .build();
    }

    @Override
    public DataTreeNode node() {
      return node;
    }

    @Override
    public DataFileType type() {
      return fileType;
    }

    @Override
    public Long transactionId() {
      return 1L;
    }

    @Override
    public long recordCount() {
      return recordCount;
    }

    @Override
    public Long pos() {
      return delegate.pos();
    }

    @Override
    public org.apache.iceberg.FileContent content() {
      return delegate.content();
    }

    @Override
    public List<Integer> equalityFieldIds() {
      return delegate.equalityFieldIds();
    }

    @Override
    public long fileSizeInBytes() {
      return delegate.fileSizeInBytes();
    }

    @Override
    public CharSequence path() {
      return delegate.path();
    }

    @Override
    public int specId() {
      return delegate.specId();
    }

    @Override
    public StructLike partition() {
      return delegate.partition();
    }

    @Override
    public FileFormat format() {
      return delegate.format();
    }

    @Override
    public DataFile copy() {
      return delegate.copy();
    }

    @Override
    public DataFile copyWithoutStats() {
      return delegate.copyWithoutStats();
    }

    @Override
    public DataFile copyWithStats(java.util.Set<Integer> columns) {
      return delegate.copyWithStats(columns);
    }

    @Override
    public List<Long> splitOffsets() {
      return delegate.splitOffsets();
    }

    @Override
    public Long dataSequenceNumber() {
      return delegate.dataSequenceNumber();
    }

    @Override
    public Long fileSequenceNumber() {
      return delegate.fileSequenceNumber();
    }

    @Override
    public Map<Integer, ByteBuffer> lowerBounds() {
      return delegate.lowerBounds();
    }

    @Override
    public Map<Integer, ByteBuffer> upperBounds() {
      return delegate.upperBounds();
    }

    @Override
    public Map<Integer, Long> columnSizes() {
      return delegate.columnSizes();
    }

    @Override
    public Map<Integer, Long> valueCounts() {
      return delegate.valueCounts();
    }

    @Override
    public Map<Integer, Long> nullValueCounts() {
      return delegate.nullValueCounts();
    }

    @Override
    public Map<Integer, Long> nanValueCounts() {
      return delegate.nanValueCounts();
    }

    @Override
    public ByteBuffer keyMetadata() {
      return delegate.keyMetadata();
    }

    @Override
    public int hashCode() {
      return node.hashCode() * 31 + fileType.hashCode();
    }

    @Override
    public boolean equals(Object obj) {
      if (!(obj instanceof MockPrimaryKeyedFile)) {
        return false;
      }
      MockPrimaryKeyedFile other = (MockPrimaryKeyedFile) obj;
      return node.equals(other.node) && fileType == other.fileType;
    }

    @Override
    public String toString() {
      return "MockPrimaryKeyedFile{node="
          + node
          + ", type="
          + fileType
          + ", records="
          + recordCount
          + "}";
    }
  }

  /** Minimal StructLike for partition values. */
  private static class TestDataStruct implements StructLike {
    private final Object[] values;

    static TestDataStruct of(Object... values) {
      return new TestDataStruct(values);
    }

    private TestDataStruct(Object[] values) {
      this.values = values;
    }

    @Override
    public int size() {
      return values.length;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(values[pos]);
    }

    @Override
    public <T> void set(int pos, T value) {
      values[pos] = value;
    }
  }
}
