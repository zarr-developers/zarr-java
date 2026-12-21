package dev.zarr.zarrjava.v2;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.core.Attributes;
import dev.zarr.zarrjava.core.chunkkeyencoding.Separator;
import dev.zarr.zarrjava.core.codec.CodecPipeline;
import dev.zarr.zarrjava.store.FilesystemStore;
import dev.zarr.zarrjava.store.MemoryStore;
import dev.zarr.zarrjava.store.Store;
import dev.zarr.zarrjava.store.StoreHandle;
import dev.zarr.zarrjava.utils.Utils;
import dev.zarr.zarrjava.v2.codec.Codec;
import dev.zarr.zarrjava.v2.codec.core.BytesCodec;
import dev.zarr.zarrjava.v2.codec.core.FortranOrderCodec;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.function.Function;
import java.util.stream.Collectors;

import static dev.zarr.zarrjava.v2.Node.makeObjectMapper;
import static dev.zarr.zarrjava.v2.Node.makeObjectWriter;

public class Array extends dev.zarr.zarrjava.core.Array implements Node {

    private final ArrayMetadata metadata;

    protected Array(StoreHandle storeHandle, ArrayMetadata arrayMetadata) throws IOException, ZarrException {
        super(storeHandle);
        this.metadata = arrayMetadata;
        this.codecPipeline = new CodecPipeline(Utils.concatArrays(
                new Codec[]{},
                // "order": "F" means the chunk is serialized column-major. Reversing all axes before
                // the BytesCodec turns its row-major serialization into a column-major one. For rank
                // 0 and 1 both orders are identical, so no codec is needed there.
                metadata.order == Order.F && metadata.ndim() > 1
                        ? new Codec[]{new FortranOrderCodec()}
                        : new Codec[]{},
                metadata.filters == null ? new Codec[]{} : metadata.filters,
                new Codec[]{new BytesCodec(arrayMetadata.endianness.toEndian())},
                metadata.compressor == null ? new Codec[]{} : new Codec[]{metadata.compressor}
        ), metadata.coreArrayMetadata);
    }

    /**
     * Opens an existing Zarr array at a specified storage location.
     *
     * @param storeHandle the storage location of the Zarr array
     * @throws IOException   throws IOException if the metadata cannot be read
     * @throws ZarrException throws ZarrException if the Zarr array cannot be opened
     */
    public static Array open(StoreHandle storeHandle) throws IOException, ZarrException {
        return fromBytes(storeHandle, storeHandle.resolve(ZARRAY).readNonNull());
    }

    /**
     * Opens an existing Zarr array from its already read {@code .zarray} bytes.
     *
     * @param storeHandle the storage location of the Zarr array
     * @param zarrayBytes the contents of the {@code .zarray} file
     * @throws IOException   throws IOException if the metadata cannot be read
     * @throws ZarrException throws ZarrException if the Zarr array cannot be opened
     */
    public static Array fromBytes(StoreHandle storeHandle, ByteBuffer zarrayBytes) throws IOException, ZarrException {
        ObjectMapper mapper = makeObjectMapper();
        ArrayMetadata metadata = mapper.readValue(Utils.toArray(zarrayBytes), ArrayMetadata.class);
        ByteBuffer zattrsBytes = storeHandle.resolve(ZATTRS).read();
        if (zattrsBytes != null) {
            metadata.attributes = mapper.readValue(Utils.toArray(zattrsBytes), Attributes.class);
        }
        return new Array(storeHandle, metadata);
    }

    /**
     * Opens an existing Zarr array at a specified storage location.
     *
     * @param path the storage location of the Zarr array
     * @throws IOException   throws IOException if the metadata cannot be read
     * @throws ZarrException throws ZarrException if the Zarr array cannot be opened
     */
    public static Array open(Path path) throws IOException, ZarrException {
        return open(new StoreHandle(new FilesystemStore(path)));
    }

    /**
     * Opens an existing Zarr array at a specified storage location.
     *
     * @param path the storage location of the Zarr array
     * @throws IOException   throws IOException if the metadata cannot be read
     * @throws ZarrException throws ZarrException if the Zarr array cannot be opened
     */
    public static Array open(String path) throws IOException, ZarrException {
        return open(Paths.get(path));
    }

    /**
     * Creates a new Zarr array with the provided metadata in an in-memory store
     *
     * @param arrayMetadata the metadata of the Zarr array
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the Zarr array cannot be created
     */
    public static Array create(ArrayMetadata arrayMetadata) throws ZarrException, IOException {
        return create(new StoreHandle(new MemoryStore()), arrayMetadata);
    }

    /**
     * Creates a new Zarr array with the provided metadata at a specified storage location. This
     * method will raise an exception if a Zarr array already exists at the specified storage
     * location.
     *
     * @param path          the storage location of the Zarr array
     * @param arrayMetadata the metadata of the Zarr array
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the Zarr array cannot be created
     */
    public static Array create(Path path, ArrayMetadata arrayMetadata)
            throws IOException, ZarrException {
        return create(new StoreHandle(new FilesystemStore(path)), arrayMetadata);
    }

    /**
     * Creates a new Zarr array with the provided metadata at a specified storage location. This
     * method will raise an exception if a Zarr array already exists at the specified storage
     * location.
     *
     * @param path          the storage location of the Zarr array
     * @param arrayMetadata the metadata of the Zarr array
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the Zarr array cannot be created
     */
    public static Array create(String path, ArrayMetadata arrayMetadata)
            throws IOException, ZarrException {
        return create(Paths.get(path), arrayMetadata);
    }

    /**
     * Creates a new Zarr array with the provided metadata at a specified storage location. This
     * method will raise an exception if a Zarr array already exists at the specified storage
     * location.
     *
     * @param storeHandle   the storage location of the Zarr array
     * @param arrayMetadata the metadata of the Zarr array
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the Zarr array cannot be created
     */
    public static Array create(StoreHandle storeHandle, ArrayMetadata arrayMetadata)
            throws IOException, ZarrException {
        return Array.create(storeHandle, arrayMetadata, false);
    }

    /**
     * Creates a new Zarr array with the provided metadata at a specified storage location. If
     * `existsOk` is false, this method will raise an exception if a Zarr array already exists at the
     * specified storage location.
     *
     * @param storeHandle   the storage location of the Zarr array
     * @param arrayMetadata the metadata of the Zarr array
     * @param existsOk      if true, no exception is raised if the Zarr array already exists
     * @throws IOException   throws IOException if the metadata cannot be serialized
     * @throws ZarrException throws ZarrException if the Zarr array cannot be created
     */
    public static Array create(StoreHandle storeHandle, ArrayMetadata arrayMetadata, boolean existsOk)
            throws IOException, ZarrException {
        StoreHandle metadataHandle = storeHandle.resolve(ZARRAY);
        if (!existsOk && metadataHandle.exists()) {
            throw new RuntimeException(
                    "Trying to create a new array in " + storeHandle + ". But " + metadataHandle
                            + " already exists.");
        }
        ObjectWriter objectWriter = makeObjectWriter();
        ByteBuffer metadataBytes = ByteBuffer.wrap(objectWriter.writeValueAsBytes(arrayMetadata));
        if (arrayMetadata.attributes != null) {
            StoreHandle attrsHandle = storeHandle.resolve(ZATTRS);
            ByteBuffer attrsBytes = ByteBuffer.wrap(
                    objectWriter.writeValueAsBytes(arrayMetadata.attributes));
            attrsHandle.set(attrsBytes);
        }
        metadataHandle.set(metadataBytes);
        return new Array(storeHandle, arrayMetadata);
    }

    public static Array create(StoreHandle storeHandle,
                               Function<ArrayMetadataBuilder, ArrayMetadataBuilder> arrayMetadataBuilderMapper,
                               boolean existsOk) throws IOException, ZarrException {
        return create(storeHandle,
                arrayMetadataBuilderMapper.apply(new ArrayMetadataBuilder()).build(), existsOk);
    }

    @Nonnull
    public static ArrayMetadataBuilder metadataBuilder() {
        return new ArrayMetadataBuilder();
    }

    @Nonnull
    public static ArrayMetadataBuilder metadataBuilder(ArrayMetadata existingMetadata) {
        return ArrayMetadataBuilder.fromArrayMetadata(existingMetadata);
    }

    public ArrayMetadata metadata() {
        return metadata;
    }

    private Array writeMetadata(ArrayMetadata newArrayMetadata) throws ZarrException, IOException {
        return Array.create(storeHandle, newArrayMetadata, true);
    }

    /**
     * Sets a new shape for the Zarr array. Only the metadata is updated by default.
     * This method returns a new instance of the Zarr array class and the old instance
     * becomes invalid.
     *
     * @param newShape the new shape of the Zarr array
     * @throws ZarrException if the new metadata is invalid
     * @throws IOException   throws IOException if the new metadata cannot be serialized
     */
    @Override
    public Array resize(long[] newShape) throws ZarrException, IOException {
        return resize(newShape, true);
    }

    /**
     * Sets a new shape for the Zarr array. This method returns a new instance of the Zarr array class
     * and the old instance becomes invalid.
     *
     * @param newShape           the new shape of the Zarr array
     * @param resizeMetadataOnly if true, only the metadata is updated; if false, chunks outside the new
     *                           bounds are deleted and boundary chunks are trimmed
     * @throws ZarrException if the new metadata is invalid
     * @throws IOException   throws IOException if the new metadata cannot be serialized
     */
    @Override
    public Array resize(long[] newShape, boolean resizeMetadataOnly) throws ZarrException, IOException {
        return resize(newShape, resizeMetadataOnly, DEFAULT_PARALLELISM);
    }

    /**
     * Sets a new shape for the Zarr array. This method returns a new instance of the Zarr array class
     * and the old instance becomes invalid.
     *
     * @param newShape           the new shape of the Zarr array
     * @param resizeMetadataOnly if true, only the metadata is updated; if false, chunks outside the new
     *                           bounds are deleted and boundary chunks are trimmed
     * @param parallel           utilizes parallelism if true when cleaning up chunks
     * @throws ZarrException if the new metadata is invalid
     * @throws IOException   throws IOException if the new metadata cannot be serialized
     */
    @Override
    public Array resize(long[] newShape, boolean resizeMetadataOnly, boolean parallel) throws ZarrException, IOException {
        if (newShape.length != metadata.ndim()) {
            throw new IllegalArgumentException(
                    "'newShape' needs to have rank '" + metadata.ndim() + "'.");
        }

        if (!resizeMetadataOnly) {
            cleanupChunksForResize(newShape, parallel);
        }

        ArrayMetadata newArrayMetadata = ArrayMetadataBuilder.fromArrayMetadata(metadata)
                .withShape(newShape)
                .build();
        return writeMetadata(newArrayMetadata);
    }


    /**
     * Sets the attributes of the Zarr array. It overwrites and removes any existing attributes. This
     * method returns a new instance of the Zarr array class and the old instance becomes invalid.
     *
     * @param newAttributes the new attributes of the Zarr array
     * @throws ZarrException throws ZarrException if the new metadata is invalid
     * @throws IOException   throws IOException if the new metadata cannot be serialized
     */
    public Array setAttributes(Attributes newAttributes) throws ZarrException, IOException {
        ArrayMetadata newArrayMetadata =
                ArrayMetadataBuilder.fromArrayMetadata(metadata, false)
                        .withAttributes(newAttributes)
                        .build();
        return writeMetadata(newArrayMetadata);
    }

    /**
     * Updates the attributes of the Zarr array. It provides a callback that gets the current
     * attributes as input and needs to return the new set of attributes. The attributes in the
     * callback may be mutated. This method overwrites and removes any existing attributes. This
     * method returns a new instance of the Zarr array class and the old instance becomes invalid.
     *
     * @param attributeMapper the callback that is used to construct the new attributes
     * @throws ZarrException throws ZarrException if the new metadata is invalid
     * @throws IOException   throws IOException if the new metadata cannot be serialized
     */
    public Array updateAttributes(Function<Attributes, Attributes> attributeMapper) throws ZarrException, IOException {
        Attributes currentAttributes = metadata.attributes != null ? new Attributes(metadata.attributes) : new Attributes();
        return setAttributes(attributeMapper.apply(currentAttributes));
    }

    @Override
    public String toString() {
        return String.format("<v2.Array {%s} (%s) %s>", storeHandle,
                Arrays.stream(metadata.shape)
                        .mapToObj(Long::toString)
                        .collect(Collectors.joining(", ")),
                metadata.dataType
        );
    }
}
