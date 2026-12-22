package dev.zarr.zarrjava;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.zarr.zarrjava.core.Attributes;
import dev.zarr.zarrjava.store.MemoryStore;
import dev.zarr.zarrjava.store.Store;
import dev.zarr.zarrjava.store.StoreHandle;
import dev.zarr.zarrjava.utils.Utils;
import dev.zarr.zarrjava.v3.DataType;
import dev.zarr.zarrjava.v3.Group;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static dev.zarr.zarrjava.core.Node.ZARR_JSON;

/**
 * Tests for writing the {@code consolidated_metadata} of a v3 group.
 */
public class ConsolidatedMetadataTest {

    private static final Set<String> EXPECTED_ENTRIES = new HashSet<>(Arrays.asList(
            "arr",
            "sub",
            "sub/nested",
            "sub/deep",
            "sub/deep/deepArray"
    ));

    /**
     * A store that cannot be listed.
     */
    static final class NonListableStore implements Store {

        private final MemoryStore delegate = new MemoryStore();

        @Override
        public boolean exists(String[] keys) {
            return delegate.exists(keys);
        }

        @Nullable
        @Override
        public ByteBuffer get(String[] keys) {
            return delegate.get(keys);
        }

        @Nullable
        @Override
        public ByteBuffer get(String[] keys, long start) {
            return delegate.get(keys, start);
        }

        @Nullable
        @Override
        public ByteBuffer get(String[] keys, long start, long end) {
            return delegate.get(keys, start, end);
        }

        @Override
        public void set(String[] keys, ByteBuffer bytes) {
            delegate.set(keys, bytes);
        }

        @Override
        public void delete(String[] keys) {
            delegate.delete(keys);
        }

        @Nonnull
        @Override
        public StoreHandle resolve(String... keys) {
            return new StoreHandle(this, keys);
        }

        @Override
        public InputStream getInputStream(String[] keys, long start, long end) {
            return delegate.getInputStream(keys, start, end);
        }

        @Override
        public long getSize(String[] keys) {
            return delegate.getSize(keys);
        }

        @Override
        public String toString() {
            return "<NonListableStore>";
        }
    }

    /**
     * Writes a v3 hierarchy:
     * <pre>
     * /            group
     * /arr         array (chunked)
     * /sub         group
     * /sub/nested  array
     * /sub/deep    group
     * /sub/deep/deepArray array
     * </pre>
     */
    static Group writeTreeV3(StoreHandle storeHandle) throws IOException, ZarrException {
        Group root = Group.create(storeHandle);
        byte[] data = new byte[64 * 64];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) i;
        }
        dev.zarr.zarrjava.v3.Array array = root.createArray("arr", b -> b
                .withShape(64, 64)
                .withDataType(DataType.UINT8)
                .withChunkShape(8, 8));
        array.write(ucar.ma2.Array.factory(ucar.ma2.DataType.BYTE, new int[]{64, 64}, data));

        Group sub = root.createGroup("sub");
        sub.createArray("nested", b -> b
                .withShape(8, 8)
                .withDataType(DataType.UINT8)
                .withChunkShape(8, 8));
        Group deep = sub.createGroup("deep");
        deep.createArray("deepArray", b -> b
                .withShape(8, 8)
                .withDataType(DataType.UINT8)
                .withChunkShape(8, 8));
        return root;
    }

    private static ObjectNode readJson(StoreHandle handle) throws IOException {
        ByteBuffer bytes = handle.resolve(ZARR_JSON).readNonNull();
        return (ObjectNode) new ObjectMapper().readTree(Utils.toArray(bytes));
    }

    private static void writeJson(StoreHandle handle, JsonNode json) throws IOException {
        handle.resolve(ZARR_JSON).set(ByteBuffer.wrap(new ObjectMapper().writeValueAsBytes(json)));
    }

    @Test
    public void testConsolidateWritesAllDescendants() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();

        JsonNode consolidated = readJson(store.resolve()).get("consolidated_metadata");
        Assertions.assertEquals("inline", consolidated.get("kind").asText());
        Assertions.assertFalse(consolidated.get("must_understand").asBoolean());

        Set<String> keys = new HashSet<>();
        consolidated.get("metadata").fieldNames().forEachRemaining(keys::add);
        Assertions.assertEquals(EXPECTED_ENTRIES, keys);
        Assertions.assertEquals("array",
                consolidated.get("metadata").get("sub/deep/deepArray").get("node_type").asText());
    }

    @Test
    public void testConsolidatedEntriesMatchTheNodesThemselves() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();

        JsonNode entries = readJson(store.resolve()).get("consolidated_metadata").get("metadata");
        for (String key : EXPECTED_ENTRIES) {
            ObjectNode fromNode = readJson(store.resolve(key.split("/")));
            fromNode.remove("consolidated_metadata");
            ObjectNode fromEntry = entries.get(key).deepCopy();
            fromEntry.remove("consolidated_metadata");
            Assertions.assertEquals(fromNode, fromEntry, key);
        }
    }

    @Test
    public void testConsolidatedMetadataIsParsedOnOpen() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();

        Group reopened = Group.open(store.resolve());
        Assertions.assertNotNull(reopened.metadata.consolidatedMetadata);
        Assertions.assertEquals(EXPECTED_ENTRIES, reopened.metadata.consolidatedMetadata.metadata.keySet());
    }

    @Test
    public void testSubgroupEntriesAreMarkedAsConsolidated() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();

        JsonNode entries = readJson(store.resolve()).get("consolidated_metadata").get("metadata");
        for (String key : Arrays.asList("sub", "sub/deep")) {
            JsonNode nested = entries.get(key).get("consolidated_metadata");
            Assertions.assertNotNull(nested, key);
            Assertions.assertEquals("inline", nested.get("kind").asText());
            Assertions.assertFalse(nested.get("must_understand").asBoolean());
            Assertions.assertEquals(0, nested.get("metadata").size());
        }
        Assertions.assertFalse(readJson(store.resolve("sub")).has("consolidated_metadata"));
    }

    @Test
    public void testNestedConsolidatedMetadataIsEmptied() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        Group root = writeTreeV3(store.resolve());
        Group.consolidateMetadata(store.resolve("sub"));
        root.consolidateMetadata();

        JsonNode entries = readJson(store.resolve()).get("consolidated_metadata").get("metadata");
        Assertions.assertEquals(0, entries.get("sub").get("consolidated_metadata").get("metadata").size());
        Assertions.assertEquals(3,
                readJson(store.resolve("sub")).get("consolidated_metadata").get("metadata").size());
    }

    @Test
    public void testUnknownFieldSurvivesConsolidation() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        Group root = writeTreeV3(store.resolve());

        ObjectNode arrayMetadata = readJson(store.resolve("arr"));
        ObjectNode extension = arrayMetadata.putObject("some_future_field");
        extension.put("must_understand", false);
        writeJson(store.resolve("arr"), arrayMetadata);

        root.consolidateMetadata();

        JsonNode entry = readJson(store.resolve()).get("consolidated_metadata").get("metadata").get("arr");
        Assertions.assertEquals(arrayMetadata, entry);
    }

    @Test
    public void testStaticConsolidateMetadata() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve());

        Group root = Group.consolidateMetadata(store.resolve());
        Assertions.assertEquals(EXPECTED_ENTRIES, root.metadata.consolidatedMetadata.metadata.keySet());

        Group sub = Group.consolidateMetadata(store.resolve("sub"));
        Assertions.assertEquals(new HashSet<>(Arrays.asList("nested", "deep", "deep/deepArray")),
                sub.metadata.consolidatedMetadata.metadata.keySet());
    }

    @Test
    public void testConsolidatingANonListableStoreFails() throws IOException {
        Group group = Group.create(new NonListableStore().resolve());
        UnsupportedOperationException exception = Assertions.assertThrows(
                UnsupportedOperationException.class, group::consolidateMetadata);
        Assertions.assertTrue(exception.getMessage().contains("NonListableStore"), exception.getMessage());
    }

    @Test
    public void testExplicitNullIsParsedAndNotWrittenBack() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve());

        ObjectNode written = readJson(store.resolve());
        written.putNull("consolidated_metadata");
        writeJson(store.resolve(), written);

        Group reopened = Group.open(store.resolve());
        Assertions.assertNull(reopened.metadata.consolidatedMetadata);

        reopened.setAttributes(new Attributes().set("a", 1));
        Assertions.assertFalse(readJson(store.resolve()).has("consolidated_metadata"));
    }

    @Test
    public void testDropConsolidatedMetadata() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        Group root = writeTreeV3(store.resolve()).consolidateMetadata();

        root.dropConsolidatedMetadata();
        Assertions.assertNull(root.metadata.consolidatedMetadata);
        Assertions.assertFalse(readJson(store.resolve()).has("consolidated_metadata"));
    }

    @Test
    public void testAttributesUpdateKeepsConsolidatedMetadata() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        Group root = writeTreeV3(store.resolve()).consolidateMetadata();

        root.setAttributes(new Attributes().set("answer", 42));

        ObjectNode written = readJson(store.resolve());
        Assertions.assertEquals(42, written.get("attributes").get("answer").asInt());
        Assertions.assertEquals(EXPECTED_ENTRIES.size(),
                written.get("consolidated_metadata").get("metadata").size());
    }

    @Test
    public void testConsolidatingIsReproducible() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();
        byte[] first = Utils.toArray(store.resolve(ZARR_JSON).readNonNull());

        Group.open(store.resolve()).consolidateMetadata();
        byte[] second = Utils.toArray(store.resolve(ZARR_JSON).readNonNull());

        Assertions.assertArrayEquals(first, second);
    }

    @Test
    public void testEntriesAreOrderedByDepthThenName() throws IOException, ZarrException {
        MemoryStore store = new MemoryStore();
        writeTreeV3(store.resolve()).consolidateMetadata();

        List<String> keys = new ArrayList<>();
        readJson(store.resolve()).get("consolidated_metadata").get("metadata")
                .fieldNames().forEachRemaining(keys::add);
        Assertions.assertEquals(
                Arrays.asList("arr", "sub", "sub/deep", "sub/nested", "sub/deep/deepArray"), keys);
    }

    @Test
    public void testConsolidatedMetadataOfAnEmptyGroup() throws IOException {
        MemoryStore store = new MemoryStore();
        Group root = Group.create(store.resolve()).consolidateMetadata();

        Assertions.assertTrue(root.metadata.consolidatedMetadata.metadata.isEmpty());
        Assertions.assertEquals(0,
                readJson(store.resolve()).get("consolidated_metadata").get("metadata").size());
    }
}
