package dev.zarr.zarrjava;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.scalableminds.bloscjava.Blosc;
import dev.zarr.zarrjava.core.Attributes;
import dev.zarr.zarrjava.v2.codec.core.BloscCodec;
import dev.zarr.zarrjava.store.FilesystemStore;
import dev.zarr.zarrjava.store.MemoryStore;
import dev.zarr.zarrjava.store.StoreHandle;
import dev.zarr.zarrjava.v2.*;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static dev.zarr.zarrjava.core.Node.ZARRAY;
import static dev.zarr.zarrjava.utils.Utils.toLongArray;

public class ZarrV2Test extends ZarrTest {
    static Stream<Function<ArrayMetadataBuilder, ArrayMetadataBuilder>> compressorBuilder() {
        return Stream.of(
                ArrayMetadataBuilder::withBloscCompressor,
                ArrayMetadataBuilder::withZlibCompressor,
                b -> b
        );
    }

    @ParameterizedTest
    @CsvSource({"blosclz,noshuffle,0", "lz4,shuffle,6", "lz4hc,bitshuffle,3", "zlib,shuffle,5", "zstd,bitshuffle,9"})
    public void testCreateBlosc(String cname, String shuffle, int clevel) throws IOException, ZarrException {
        Array array = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_create_blosc", cname + "_" + shuffle + "_" + clevel),
                Array.metadataBuilder()
                        .withShape(10, 10)
                        .withDataType(DataType.UINT8)
                        .withChunks(5, 5)
                        .withFillValue(1)
                        .withBloscCompressor(cname, shuffle, clevel)
                        .build()
        );
        array.write(new long[]{2, 2}, ucar.ma2.Array.factory(ucar.ma2.DataType.UBYTE, new int[]{8, 8}));

        ucar.ma2.Array outArray = array.read(new long[]{2, 2}, new long[]{8, 8});
        Assertions.assertEquals(8 * 8, outArray.getSize());
        Assertions.assertEquals(0, outArray.getByte(0));
    }

    /**
     * Blosc may be configured with a 'shuffle' of -1, meaning that it picks the shuffle variant
     * itself when the chunks are written: bit shuffle for single-byte items, byte shuffle
     * otherwise. Other implementations write that value to the metadata, so it needs to be
     * readable here. They also tend to omit 'typesize', so the item size is only known once the
     * data type has been read.
     */
    @ParameterizedTest
    @CsvSource({"UINT8,BIT_SHUFFLE", "UINT16,BYTE_SHUFFLE"})
    public void testReadBloscAutoShuffle(String dataType, String expectedShuffle)
            throws IOException, ZarrException {
        String arrayName = "v2_blosc_autoshuffle_" + dataType;
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve(arrayName);
        DataType zarrDataType = DataType.valueOf(dataType);
        ucar.ma2.Array testData =
                ucar.ma2.Array.factory(zarrDataType.getMA2DataType(), new int[]{16, 16});
        for (int i = 0; i < testData.getSize(); i++) {
            testData.setInt(i, i % 128);
        }
        Array array = Array.create(
                storeHandle,
                Array.metadataBuilder()
                        .withShape(16, 16)
                        .withDataType(zarrDataType)
                        .withChunks(8, 8)
                        .withBloscCompressor("zstd", "shuffle", 5)
                        .build()
        );
        array.write(testData);

        Path zarrayPath = TESTOUTPUT.resolve(arrayName).resolve(ZARRAY);
        String zarray = new String(Files.readAllBytes(zarrayPath));
        String autoShuffleZarray = zarray
                .replaceFirst("\"shuffle\"\\s*:\\s*1", "\"shuffle\": -1")
                .replaceFirst("\"typesize\"\\s*:\\s*\\d+\\s*,\\s*", "");
        Assertions.assertTrue(autoShuffleZarray.contains("\"shuffle\": -1"), zarray);
        Assertions.assertFalse(autoShuffleZarray.contains("typesize"), zarray);
        Files.write(zarrayPath, autoShuffleZarray.getBytes());

        Array reopenedArray = Array.open(storeHandle);
        Assertions.assertEquals(
                Blosc.Shuffle.valueOf(expectedShuffle),
                ((BloscCodec) reopenedArray.metadata().compressor).shuffle
        );
        ucar.ma2.Array readData = reopenedArray.read();
        Assertions.assertEquals(16 * 16, readData.getSize());
        Assertions.assertEquals(127, readData.getInt(127));
    }

    @ParameterizedTest
    @ValueSource(strings = {"gzip", "zlib"})
    public void testReadDefaultCompressionLevel(String compressorId)
            throws IOException, ZarrException {
        String arrayName = "v2_default_level_" + compressorId;
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve(arrayName);
        ucar.ma2.Array testData =
                ucar.ma2.Array.factory(ucar.ma2.DataType.UBYTE, new int[]{16, 16});
        for (int i = 0; i < testData.getSize(); i++) {
            testData.setInt(i, i % 128);
        }
        ArrayMetadataBuilder metadataBuilder = Array.metadataBuilder()
                .withShape(16, 16)
                .withDataType(DataType.UINT8)
                .withChunks(8, 8);
        Array array = Array.create(
                storeHandle,
                (compressorId.equals("gzip")
                        ? metadataBuilder.withGzipCompressor(1)
                        : metadataBuilder.withZlibCompressor(1)).build()
        );
        array.write(testData);

        Path zarrayPath = TESTOUTPUT.resolve(arrayName).resolve(ZARRAY);
        String zarray = new String(Files.readAllBytes(zarrayPath));
        String defaultLevelZarray = zarray.replaceFirst("\"level\"\\s*:\\s*1", "\"level\": -1");
        Assertions.assertTrue(defaultLevelZarray.contains("\"level\": -1"), zarray);
        Files.write(zarrayPath, defaultLevelZarray.getBytes());

        Array reopenedArray = Array.open(storeHandle);
        ucar.ma2.Array readData = reopenedArray.read();
        Assertions.assertEquals(16 * 16, readData.getSize());
        Assertions.assertEquals(127, readData.getInt(127));
    }

    @ParameterizedTest
    @CsvSource({
            "BOOL", "FLOAT64"
    })
    public void testReadBloscDetectTypesize(DataType dt) throws IOException, ZarrException {
        String arrayname = dt == DataType.BOOL ? "bool" : "double";
        StoreHandle storeHandle = new FilesystemStore(TESTDATA).resolve("v2_sample", arrayname);
        Array array = Array.open(storeHandle);
        array.read(new long[]{0, 0, 0}, new long[]{3, 4, 5});
        Assertions.assertEquals(dt, array.metadata().dataType);
    }

    @Test
    public void testCreate() throws IOException, ZarrException {
        DataType dataType = DataType.UINT32;

        Array array = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_create"),
                Array.metadataBuilder()
                        .withShape(10, 10)
                        .withDataType(dataType)
                        .withChunks(5, 5)
                        .withFillValue(2)
                        .build()
        );
        array.write(new long[]{2, 2}, ucar.ma2.Array.factory(dataType.getMA2DataType(), new int[]{8, 8}));

        ucar.ma2.Array outArray = array.read(new long[]{2, 2}, new long[]{8, 8});
        Assertions.assertEquals(8 * 8, outArray.getSize());
        Assertions.assertEquals(0, outArray.getByte(0));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 5, 9})
    public void testCreateZlib(int level) throws IOException, ZarrException {
        Array array = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_create_zlib", String.valueOf(level)),
                Array.metadataBuilder()
                        .withShape(15, 10)
                        .withDataType(DataType.UINT8)
                        .withChunks(4, 5)
                        .withFillValue(5)
                        .withZlibCompressor(level)
                        .build()
        );
        array.write(new long[]{2, 2}, ucar.ma2.Array.factory(ucar.ma2.DataType.UBYTE, new int[]{7, 6}));

        ucar.ma2.Array outArray = array.read(new long[]{2, 2}, new long[]{7, 6});
        Assertions.assertEquals(7 * 6, outArray.getSize());
        Assertions.assertEquals(0, outArray.getByte(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"BOOL", "INT8", "UINT8", "INT16", "UINT16", "INT32", "UINT32", "INT64", "UINT64", "FLOAT32", "FLOAT64", "INT16_BE", "UINT16_BE", "INT32_BE", "UINT32_BE", "INT64_BE", "UINT64_BE", "FLOAT32_BE", "FLOAT64_BE"})
    public void testNoFillValue(DataType dataType) throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("v2_no_fillvalue", dataType.name());

        Array array = Array.create(
                storeHandle,
                Array.metadataBuilder()
                        .withShape(15, 10)
                        .withDataType(dataType)
                        .withChunks(4, 5)
                        .build()
        );
        Assertions.assertNull(array.metadata().fillValue);

        ucar.ma2.Array outArray = array.read(new long[]{0, 0}, new long[]{1, 1});
        if (dataType == DataType.BOOL) {
            Assertions.assertFalse(outArray.getBoolean(0));
        } else {
            Assertions.assertEquals(0, outArray.getByte(0));
        }

        Array array2 = Array.open(
                storeHandle
        );
        Assertions.assertNull(array2.metadata().fillValue);
    }

    @Test
    public void testOpen() throws ZarrException, IOException {
        StoreHandle arrayHandle = new FilesystemStore(TESTDATA).resolve("v2_sample", "subgroup", "array");
        StoreHandle groupHandle = new FilesystemStore(TESTDATA).resolve("v2_sample");
        StoreHandle v3Handle = new FilesystemStore(TESTDATA).resolve("l4_sample");

        Array array = (Array) Node.open(arrayHandle);
        Assertions.assertEquals(3, array.metadata().shape.length);

        array = (Array) dev.zarr.zarrjava.core.Array.open(arrayHandle);
        Assertions.assertEquals(3, array.metadata().shape.length);

        array = (Array) dev.zarr.zarrjava.core.Node.open(arrayHandle);
        Assertions.assertEquals(3, array.metadata().shape.length);

        Group group = (Group) Node.open(groupHandle);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        group = (Group) dev.zarr.zarrjava.core.Group.open(groupHandle);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        group = (Group) dev.zarr.zarrjava.core.Node.open(groupHandle);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(TESTDATA.resolve("non_existing")));
        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(v3Handle));
        Assertions.assertThrows(NoSuchFileException.class, () -> Group.open(v3Handle));
        Assertions.assertThrows(NoSuchFileException.class, () -> Array.open(v3Handle));
    }

    @Test
    public void testOpenOverloads() throws ZarrException, IOException {
        Path arrayPath = TESTDATA.resolve("v2_sample").resolve("subgroup").resolve("array");
        Path groupPath = TESTDATA.resolve("v2_sample");
        Path v3GroupPath = TESTDATA.resolve("l4_sample");

        Array array = (Array) Node.open(arrayPath);
        Assertions.assertEquals(3, array.metadata().shape.length);
        array = (Array) Node.open(arrayPath.toString());
        Assertions.assertEquals(3, array.metadata().shape.length);

        array = (Array) dev.zarr.zarrjava.core.Array.open(arrayPath);
        Assertions.assertEquals(3, array.metadata().shape.length);
        array = (Array) dev.zarr.zarrjava.core.Array.open(arrayPath.toString());
        Assertions.assertEquals(3, array.metadata().shape.length);

        array = (Array) dev.zarr.zarrjava.core.Node.open(arrayPath);
        Assertions.assertEquals(3, array.metadata().shape.length);
        array = (Array) dev.zarr.zarrjava.core.Node.open(arrayPath.toString());
        Assertions.assertEquals(3, array.metadata().shape.length);

        Group group = (Group) Node.open(groupPath);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));
        group = (Group) Node.open(groupPath.toString());
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        group = (Group) dev.zarr.zarrjava.core.Group.open(groupPath);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));
        group = (Group) dev.zarr.zarrjava.core.Group.open(groupPath.toString());
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        group = (Group) dev.zarr.zarrjava.core.Node.open(groupPath);
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));
        group = (Group) dev.zarr.zarrjava.core.Node.open(groupPath.toString());
        Assertions.assertInstanceOf(Group.class, group.get("subgroup"));

        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(TESTDATA.resolve("non_existing")));
        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(TESTDATA.resolve("non_existing").toString()));

        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(v3GroupPath));
        Assertions.assertThrows(NoSuchFileException.class, () -> Node.open(v3GroupPath.toString()));

        Assertions.assertThrows(NoSuchFileException.class, () -> Group.open(v3GroupPath));
        Assertions.assertThrows(NoSuchFileException.class, () -> Group.open(v3GroupPath.toString()));

        Assertions.assertThrows(NoSuchFileException.class, () -> Array.open(v3GroupPath));
        Assertions.assertThrows(NoSuchFileException.class, () -> Array.open(v3GroupPath.toString()));
    }

    @Test
    public void testCreateArray() throws ZarrException, IOException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testCreateArrayV2");
        Path storeHandlePath = TESTOUTPUT.resolve("testCreateArrayV2Path");
        String storeHandleString = String.valueOf(TESTOUTPUT.resolve("testCreateArrayV2String"));
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(5, 5)
                .build();

        Array.create(storeHandle, arrayMetadata);
        Assertions.assertTrue(storeHandle.resolve(".zarray").exists());

        Array.create(storeHandlePath, arrayMetadata);
        Assertions.assertTrue(Files.exists(storeHandlePath.resolve(".zarray")));

        Array.create(storeHandleString, arrayMetadata);
        Assertions.assertTrue(Files.exists(Paths.get(storeHandleString).resolve(".zarray")));
    }

    @Test
    public void testGroup() throws IOException, ZarrException {
        FilesystemStore fsStore = new FilesystemStore(TESTOUTPUT);

        Group group = Group.create(fsStore.resolve("v2_testgroup"));
        Group group2 = group.createGroup("test2");
        Array array = group2.createArray("array", b ->
                b.withShape(10, 10)
                        .withDataType(DataType.UINT8)
                        .withChunks(5, 5)
        );
        array.write(new long[]{2, 2}, ucar.ma2.Array.factory(ucar.ma2.DataType.UBYTE, new int[]{8, 8}));
        Array[] arrays = group.list().filter(n -> n instanceof Array).toArray(Array[]::new);
        Assertions.assertEquals(1, arrays.length);
        Assertions.assertArrayEquals(new int[]{5, 5}, arrays[0].metadata().chunks);
    }

    @Test
    public void testCreateGroup() throws ZarrException, IOException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testCreateGroupV2");
        Path storeHandlePath = TESTOUTPUT.resolve("testCreateGroupV2Path");
        String storeHandleString = String.valueOf(TESTOUTPUT.resolve("testCreateGroupV2String"));

        Group.create(storeHandle);
        Assertions.assertTrue(storeHandle.resolve(".zgroup").exists());

        Group.create(storeHandlePath);
        Assertions.assertTrue(Files.exists(storeHandlePath.resolve(".zgroup")));

        Group.create(storeHandleString);
        Assertions.assertTrue(Files.exists(Paths.get(storeHandleString).resolve(".zgroup")));

        Group.create(storeHandleString, new Attributes(b -> b.set("some", "value")));
        Assertions.assertTrue(Files.exists(Paths.get(storeHandleString).resolve(".zgroup")));
        Assertions.assertTrue(Files.exists(Paths.get(storeHandleString).resolve(".zattrs")));
    }

    @Test
    public void testAttributes() throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testAttributesV2");

        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(5, 5)
                .putAttribute("specific", "attribute")
                .withAttributes(defaultTestAttributes())
                .withAttributes(new Attributes() {{
                    put("another", "attribute");
                }})
                .build();

        Array array = Array.create(storeHandle, arrayMetadata);
        assertContainsTestAttributes(array.metadata().attributes());
        Assertions.assertEquals("attribute", array.metadata().attributes().getString("specific"));
        Assertions.assertEquals("attribute", array.metadata().attributes().getString("another"));

        Array arrayOpened = Array.open(storeHandle);
        assertContainsTestAttributes(array.metadata().attributes());
        Assertions.assertEquals("attribute", arrayOpened.metadata().attributes().getString("another"));
        Assertions.assertEquals("attribute", arrayOpened.metadata().attributes().getString("specific"));
    }

    @Test
    public void testSetAndUpdateAttributes() throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testSetAttributesV2");

        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(5, 5)
                .withAttributes(new Attributes(b -> b.set("some", "value")))
                .build();

        Array array = Array.create(storeHandle, arrayMetadata);
        Assertions.assertEquals("value", array.metadata().attributes().getString("some"));
        array.setAttributes(defaultTestAttributes());
        array = Array.open(storeHandle);
        assertContainsTestAttributes(array.metadata().attributes());
        Assertions.assertNull(array.metadata().attributes().get("some"));

        // add attribute
        array = array.updateAttributes(b -> b.set("new_attribute", "new_value"));
        Assertions.assertEquals("new_value", array.metadata().attributes().getString("new_attribute"));
        array = Array.open(storeHandle);
        Assertions.assertEquals("new_value", array.metadata().attributes().getString("new_attribute"));

        // delete attribute
        array = array.updateAttributes(b -> b.delete("new_value"));
        Assertions.assertNull(array.metadata().attributes().get("new_value"));
        array = Array.open(storeHandle);
        Assertions.assertNull(array.metadata().attributes().get("new_value"));

        assertContainsTestAttributes(array.metadata().attributes());
    }

    @Test
    public void testUpdateAttributesBehavior() throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testUpdateAttributesBehaviorV2");
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(5, 5)
                .withAttributes(new Attributes(b -> b.set("key1", "val1")))
                .build();

        Array array1 = Array.create(storeHandle, arrayMetadata);
        Array array2 = array1.updateAttributes(attrs -> attrs.set("key2", "val2"));

        Assertions.assertNotSame(array1, array2);
        Assertions.assertEquals("val1", array1.metadata().attributes().get("key1"));
        Assertions.assertNull(array1.metadata().attributes().get("key2"));

        Assertions.assertEquals("val1", array2.metadata().attributes().get("key1"));
        Assertions.assertEquals("val2", array2.metadata().attributes().get("key2"));

        // Re-opening should show the updated attributes
        Array array3 = Array.open(storeHandle);
        Assertions.assertEquals("val2", array3.metadata().attributes().get("key2"));
    }

    @Test
    public void testResizeArray() throws IOException, ZarrException {
        int[] testData = new int[10 * 10];
        Arrays.setAll(testData, p -> p);

        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testResizeArrayV2");
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT32)
                .withChunks(5, 5)
                .withFillValue(1)
                .build();
        ucar.ma2.DataType ma2DataType = arrayMetadata.dataType.getMA2DataType();
        Array array = Array.create(storeHandle, arrayMetadata);
        array.write(new long[]{0, 0}, ucar.ma2.Array.factory(ma2DataType, new int[]{10, 10}, testData));

        array = array.resize(new long[]{20, 15});
        Assertions.assertArrayEquals(new int[]{20, 15}, array.read().getShape());

        ucar.ma2.Array data = array.read(new long[]{0, 0}, new long[]{10, 10});
        Assertions.assertArrayEquals(testData, (int[]) data.get1DJavaArray(ma2DataType));

        data = array.read(new long[]{10, 10}, new long[]{5, 5});
        int[] expectedData = new int[5 * 5];
        Arrays.fill(expectedData, 1);
        Assertions.assertArrayEquals(expectedData, (int[]) data.get1DJavaArray(ma2DataType));

        Array reopenedArray = Array.open(storeHandle);
        Assertions.assertArrayEquals(new int[]{20, 15}, reopenedArray.read().getShape());
    }

    @Test
    public void testResizeArrayShrink() throws IOException, ZarrException {
        int[] testData = new int[10 * 10];
        Arrays.setAll(testData, p -> p);

        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testResizeArrayShrinkV2");
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT32)
                .withChunks(5, 5)
                .build();
        ucar.ma2.DataType ma2DataType = arrayMetadata.dataType.getMA2DataType();
        Array array = Array.create(storeHandle, arrayMetadata);
        array.write(new long[]{0, 0}, ucar.ma2.Array.factory(ma2DataType, new int[]{10, 10}, testData));

        array = array.resize(new long[]{5, 5});
        Assertions.assertArrayEquals(new int[]{5, 5}, array.read().getShape());

        ucar.ma2.Array data = array.read();
        int[] expectedData = new int[5 * 5];
        for (int i = 0; i < 5; i++) {
            System.arraycopy(testData, i * 10, expectedData, i * 5, 5);
        }
        Assertions.assertArrayEquals(expectedData, (int[]) data.get1DJavaArray(ma2DataType));
    }

    @Test
    public void testResizeArrayShrinkWithChunkCleanup() throws IOException, ZarrException {
        int[] testData = new int[10 * 10];
        Arrays.setAll(testData, p -> p);

        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testResizeArrayShrinkWithChunkCleanupV2");
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT32)
                .withChunks(5, 5)
                .withFillValue(99)
                .build();
        ucar.ma2.DataType ma2DataType = arrayMetadata.dataType.getMA2DataType();
        Array array = Array.create(storeHandle, arrayMetadata);
        array.write(new long[]{0, 0}, ucar.ma2.Array.factory(ma2DataType, new int[]{10, 10}, testData));

        // Verify all 4 chunks exist before resize
        Assertions.assertTrue(storeHandle.resolve("0.0").exists());
        Assertions.assertTrue(storeHandle.resolve("0.1").exists());
        Assertions.assertTrue(storeHandle.resolve("1.0").exists());
        Assertions.assertTrue(storeHandle.resolve("1.1").exists());

        // Resize with chunk cleanup (resizeMetadataOnly=false)
        array = array.resize(new long[]{5, 5}, false);
        Assertions.assertArrayEquals(new int[]{5, 5}, array.read().getShape());

        // Verify only chunk (0,0) still exists
        Assertions.assertTrue(storeHandle.resolve("0.0").exists());
        Assertions.assertFalse(storeHandle.resolve("0.1").exists());
        Assertions.assertFalse(storeHandle.resolve("1.0").exists());
        Assertions.assertFalse(storeHandle.resolve("1.1").exists());

        ucar.ma2.Array data = array.read();
        int[] expectedData = new int[5 * 5];
        for (int i = 0; i < 5; i++) {
            System.arraycopy(testData, i * 10, expectedData, i * 5, 5);
        }
        Assertions.assertArrayEquals(expectedData, (int[]) data.get1DJavaArray(ma2DataType));
    }

    @Test
    public void testResizeArrayShrinkWithBoundaryTrimming() throws IOException, ZarrException {
        int[] testData = new int[10 * 10];
        Arrays.setAll(testData, p -> p);

        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testResizeArrayShrinkWithBoundaryTrimmingV2");
        ArrayMetadata arrayMetadata = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT32)
                .withChunks(5, 5)
                .withFillValue(99)
                .build();
        ucar.ma2.DataType ma2DataType = arrayMetadata.dataType.getMA2DataType();
        Array array = Array.create(storeHandle, arrayMetadata);
        array.write(new long[]{0, 0}, ucar.ma2.Array.factory(ma2DataType, new int[]{10, 10}, testData));

        // Resize to 7x7 (crosses chunk boundary, should trim boundary chunks)
        array = array.resize(new long[]{7, 7}, false);
        Assertions.assertArrayEquals(new int[]{7, 7}, array.read().getShape());

        // Verify chunks (0,0), (0,1), (1,0), (1,1) still exist (boundary trimmed, not deleted)
        Assertions.assertTrue(storeHandle.resolve("0.0").exists());
        Assertions.assertTrue(storeHandle.resolve("0.1").exists());
        Assertions.assertTrue(storeHandle.resolve("1.0").exists());
        Assertions.assertTrue(storeHandle.resolve("1.1").exists());

        // Now resize to expand again and check that trimmed area has fill value
        array = array.resize(new long[]{10, 10}, true);
        ucar.ma2.Array data = array.read(new long[]{7, 0}, new long[]{3, 10});
        // All values in rows 7-9 should be fill value (99)
        int[] expectedFillData = new int[3 * 10];
        Arrays.fill(expectedFillData, 99);
        Assertions.assertArrayEquals(expectedFillData, (int[]) data.get1DJavaArray(ma2DataType));
    }

    @Test
    public void testGroupAttributes() throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testGroupAttributesV2");

        Group group = Group.create(storeHandle, new Attributes() {{
            put("group_attr", "group_value");
        }});

        Assertions.assertEquals("group_value", group.metadata().attributes().getString("group_attr"));

        group = Group.open(storeHandle);
        Assertions.assertEquals("group_value", group.metadata().attributes().getString("group_attr"));
    }

    @ParameterizedTest
    @MethodSource("compressorBuilder")
    public void testZarrJsonFormat(Function<ArrayMetadataBuilder, ArrayMetadataBuilder> compressorBuilder) throws ZarrException, IOException {
        // regression test: ensure that 'id' keyword of codecs is only written once.
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testZarrJsonFormatV2").resolve(String.valueOf(compressorBuilder.hashCode()));
        ArrayMetadataBuilder builder = Array.metadataBuilder()
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(6, 6);
        builder = compressorBuilder.apply(builder);
        Array.create(storeHandle, builder.build());

        try (BufferedReader reader = Files.newBufferedReader(storeHandle.resolve(ZARRAY).toPath())) {
            String jsonInString = reader.lines().collect(Collectors.joining(System.lineSeparator()));
            JsonNode JSON = new ObjectMapper().readTree(jsonInString);
            Assertions.assertEquals(JSON.toPrettyString(), jsonInString);
        }
    }

    @ParameterizedTest
    @CsvSource({"|u1,UINT8", "<u1,UINT8", ">u1,UINT8", ">i1,INT8", "<b1,BOOL", ">u2,UINT16_BE"})
    public void testReadDataTypeWithAnyByteOrder(String dtype, DataType expected) throws ZarrException, IOException {
        StoreHandle storeHandle = new MemoryStore().resolve("array");
        storeHandle.resolve(ZARRAY).set(ByteBuffer.wrap(("{\"zarr_format\": 2, \"shape\": [2], \"chunks\": [2], " +
                "\"dtype\": \"" + dtype + "\", \"compressor\": null, \"fill_value\": 0, \"filters\": null, " +
                "\"order\": \"C\"}").getBytes(StandardCharsets.UTF_8)));
        Assertions.assertEquals(expected, Array.open(storeHandle).metadata().dataType);
    }

    @Test
    public void testMemoryStore() throws ZarrException, IOException {
        StoreHandle storeHandle = new MemoryStore().resolve();
        Group group = Group.create(storeHandle);
        Array array = group.createArray("array", b -> b
                .withShape(10, 10)
                .withDataType(DataType.UINT8)
                .withChunks(5, 5)
        );
        group.createGroup("subgroup");
        Assertions.assertEquals(2, group.list().count());
    }

    @Test
    public void testDefaultChunkShape() throws IOException, ZarrException {
        // Test with a small array (< 512 elements per dimension)
        Array smallArray = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_default_chunks_small"),
                Array.metadataBuilder()
                        .withShape(100, 50)
                        .withDataType(DataType.UINT8)
                        .build()
        );
        Assertions.assertEquals(2, smallArray.metadata().chunks.length);
        // Both dimensions < 512, so chunks should equal shape
        Assertions.assertEquals(100, smallArray.metadata().chunks[0]);
        Assertions.assertEquals(50, smallArray.metadata().chunks[1]);

        // Test with a larger array (> 512 elements per dimension)
        Array largeArray = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_default_chunks_large"),
                Array.metadataBuilder()
                        .withShape(2000, 1500)
                        .withDataType(DataType.UINT8)
                        .build()
        );
        Assertions.assertEquals(2, largeArray.metadata().chunks.length);
        // Chunks should be calculated based on division by 512
        Assertions.assertTrue(largeArray.metadata().chunks[0] > 0);
        Assertions.assertTrue(largeArray.metadata().chunks[0] < 2000);
        Assertions.assertTrue(largeArray.metadata().chunks[1] > 0);
        Assertions.assertTrue(largeArray.metadata().chunks[1] < 1500);

        // Test with mixed dimensions
        Array mixedArray = Array.create(
                new FilesystemStore(TESTOUTPUT).resolve("v2_default_chunks_mixed"),
                Array.metadataBuilder()
                        .withShape(1024, 100, 2048)
                        .withDataType(DataType.UINT8)
                        .build()
        );
        Assertions.assertEquals(3, mixedArray.metadata().chunks.length);
        // Verify chunks are reasonable
        Assertions.assertTrue(mixedArray.metadata().chunks[0] > 0);
        Assertions.assertTrue(mixedArray.metadata().chunks[0] <= 1024);
        Assertions.assertEquals(100, mixedArray.metadata().chunks[1]);  // < 512, should equal shape
        Assertions.assertTrue(mixedArray.metadata().chunks[2] > 0);
        Assertions.assertTrue(mixedArray.metadata().chunks[2] <= 2048);
    }

    static Stream<Arguments> signedZeroFillValueProvider() {
        Stream.Builder<Arguments> builder = Stream.builder();
        for (DataType dataType : new DataType[]{DataType.FLOAT32, DataType.FLOAT64}) {
            builder.add(Arguments.of(dataType, 0.0, -0.0));
            builder.add(Arguments.of(dataType, -0.0, 0.0));
            builder.add(Arguments.of(dataType, 0.0, 0.0));
            builder.add(Arguments.of(dataType, -0.0, -0.0));
        }
        return builder.build();
    }

    /**
     * A chunk of -0.0 is not a chunk of +0.0: it needs to be persisted and read back with its sign
     * bit.
     */
    @ParameterizedTest
    @MethodSource("signedZeroFillValueProvider")
    public void testSignedZeroFillValue(DataType dataType, double fillValue, double dataValue)
            throws IOException, ZarrException {
        StoreHandle storeHandle = new MemoryStore().resolve("signed_zero_fill_value");
        Array array = Array.create(
                storeHandle,
                Array.metadataBuilder()
                        .withShape(2, 2)
                        .withDataType(dataType)
                        .withChunks(2, 2)
                        .withFillValue(fillValue)
                        .build()
        );

        ucar.ma2.Array data = ucar.ma2.Array.factory(dataType.getMA2DataType(), new int[]{2, 2});
        for (int i = 0; i < data.getSize(); i++) {
            data.setDouble(i, dataValue);
        }
        array.write(data);

        boolean signsDiffer =
                Double.doubleToRawLongBits(dataValue) != Double.doubleToRawLongBits(fillValue);
        Assertions.assertEquals(signsDiffer, storeHandle.resolve("0.0").exists());
        assertSameFloatingPointValues(data, Array.open(storeHandle).read());
    }

    @ParameterizedTest
    @MethodSource("dataTypeProviderV2")
    public void testEndianness(DataType dataType) throws IOException, ZarrException {
        StoreHandle storeHandle = new FilesystemStore(TESTOUTPUT).resolve("testEndiannessV2").resolve(dataType.name());
        ucar.ma2.Array testData = testdata(dataType);

        Array array = Array.create(
                storeHandle,
                Array.metadataBuilder()
                        .withShape(toLongArray(testData.getShape()))
                        .withDataType(dataType)
                        .build()
        );
        array.write(testData);
        Array reopenedArray = Array.open(storeHandle);
        ucar.ma2.Array readData = reopenedArray.read();
        assertIsTestdata(readData, dataType);
    }
}
