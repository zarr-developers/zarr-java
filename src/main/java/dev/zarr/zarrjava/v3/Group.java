package dev.zarr.zarrjava.v3;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.core.Attributes;
import dev.zarr.zarrjava.store.FilesystemStore;
import dev.zarr.zarrjava.store.MemoryStore;
import dev.zarr.zarrjava.store.Store;
import dev.zarr.zarrjava.store.StoreHandle;
import dev.zarr.zarrjava.utils.Utils;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static dev.zarr.zarrjava.v3.Node.makeObjectMapper;
import static dev.zarr.zarrjava.v3.Node.makeObjectWriter;


public class Group extends dev.zarr.zarrjava.core.Group implements Node {

    /**
     * Keys that hold metadata of a v3 group itself and never point at a child node.
     */
    private static final Set<String> METADATA_KEYS = Collections.singleton(ZARR_JSON);

    private static final Logger LOGGER = Logger.getLogger(Group.class.getName());

    /**
     * Order of the consolidated metadata entries: shallow paths first, then case-insensitively by
     * name. Makes consolidating the same hierarchy twice produce an identical file.
     */
    private static final Comparator<String> CONSOLIDATED_KEY_ORDER = Comparator
            .comparingInt((String key) -> (int) key.chars().filter(c -> c == '/').count())
            .thenComparing(key -> Normalizer.normalize(key, Normalizer.Form.NFKC).toLowerCase(Locale.ROOT))
            .thenComparing(Comparator.naturalOrder());

    public GroupMetadata metadata;

    protected Group(@Nonnull StoreHandle storeHandle, @Nonnull GroupMetadata groupMetadata) throws IOException {
        super(storeHandle);
        this.metadata = groupMetadata;
    }

    /**
     * Opens an existing Zarr group at a specified storage location.
     *
     * @param storeHandle the storage location of the Zarr group
     * @throws IOException if the metadata cannot be read
     */
    public static Group open(@Nonnull StoreHandle storeHandle) throws IOException {
        return fromBytes(storeHandle, storeHandle.resolve(ZARR_JSON).readNonNull());
    }

    /**
     * Opens an existing Zarr group from its already read {@code zarr.json} bytes.
     *
     * @param storeHandle   the storage location of the Zarr group
     * @param zarrJsonBytes the contents of the {@code zarr.json} file
     * @throws IOException if the metadata cannot be read
     */
    public static Group fromBytes(@Nonnull StoreHandle storeHandle, @Nonnull ByteBuffer zarrJsonBytes) throws IOException {
        return new Group(storeHandle, makeObjectMapper().readValue(Utils.toArray(zarrJsonBytes), GroupMetadata.class));
    }


    /**
     * Opens an existing Zarr group at a specified storage location.
     *
     * @param path the storage location of the Zarr group
     * @throws IOException if the metadata cannot be read
     */
    public static Group open(Path path) throws IOException {
        return open(new StoreHandle(new FilesystemStore(path)));
    }

    /**
     * Opens an existing Zarr group at a specified storage location.
     *
     * @param path the storage location of the Zarr group
     * @throws IOException if the metadata cannot be read
     */
    public static Group open(String path) throws IOException {
        return open(Paths.get(path));
    }

    /**
     * Creates a new Zarr group with default metadata in an in-memory store.
     *
     * @throws IOException if the metadata cannot be serialized
     */
    public static Group create() throws IOException {
        return new Group(new MemoryStore().resolve(), GroupMetadata.defaultValue()).writeMetadata();
    }

    /**
     * Creates a new Zarr group with the provided attributes in an in-memory store.
     *
     * @param attributes the attributes of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the attributes are invalid
     */
    public static Group create(@Nonnull Attributes attributes) throws IOException, ZarrException {
        return new Group(new MemoryStore().resolve(), new GroupMetadata(attributes)).writeMetadata();
    }

    /**
     * Creates a new Zarr group with the provided metadata in an in-memory store.
     *
     * @param groupMetadata the metadata of the Zarr group
     * @throws IOException if the metadata cannot be serialized
     */
    public static Group create(@Nonnull GroupMetadata groupMetadata) throws IOException {
        return new Group(new MemoryStore().resolve(), groupMetadata).writeMetadata();
    }

    /**
     * Creates a new Zarr group with the provided metadata at a specified storage location.
     *
     * @param storeHandle   the storage location of the Zarr group
     * @param groupMetadata the metadata of the Zarr group
     * @throws IOException if the metadata cannot be serialized
     */
    public static Group create(@Nonnull StoreHandle storeHandle, @Nonnull GroupMetadata groupMetadata) throws IOException {
        return new Group(storeHandle, groupMetadata).writeMetadata();
    }

    /**
     * Creates a new Zarr group with the provided attributes at a specified storage location.
     *
     * @param storeHandle the storage location of the Zarr group
     * @param attributes  the attributes of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the attributes are invalid
     */
    public static Group create(@Nonnull StoreHandle storeHandle, @Nonnull Attributes attributes) throws IOException, ZarrException {
        return create(storeHandle, new GroupMetadata(attributes));
    }

    /**
     * Creates a new Zarr group with default metadata at a specified storage location.
     *
     * @param storeHandle the storage location of the Zarr group
     * @throws IOException if the metadata cannot be serialized
     */
    public static Group create(@Nonnull StoreHandle storeHandle) throws IOException {
        return create(storeHandle, GroupMetadata.defaultValue());
    }

    /**
     * Creates a new Zarr group with the provided metadata at a specified storage location.
     *
     * @param path          the storage location of the Zarr group
     * @param groupMetadata the metadata of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the metadata is invalid
     */
    public static Group create(Path path, GroupMetadata groupMetadata) throws IOException, ZarrException {
        return create(new FilesystemStore(path).resolve(), groupMetadata);
    }

    /**
     * Creates a new Zarr group with the provided metadata at a specified storage location.
     *
     * @param path          the storage location of the Zarr group
     * @param groupMetadata the metadata of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the metadata is invalid
     */
    public static Group create(String path, GroupMetadata groupMetadata) throws IOException, ZarrException {
        return create(Paths.get(path), groupMetadata);
    }

    /**
     * Creates a new Zarr group with default metadata at a specified storage location.
     *
     * @param path the storage location of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the metadata is invalid
     */
    public static Group create(Path path) throws IOException, ZarrException {
        return create(new FilesystemStore(path).resolve());
    }

    /**
     * Creates a new Zarr group with default metadata at a specified storage location.
     *
     * @param path the storage location of the Zarr group
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the metadata is invalid
     */
    public static Group create(String path) throws IOException, ZarrException {
        return create(Paths.get(path));
    }

    /**
     * Retrieves a node (group or array) at the specified key within the current group.
     *
     * @param key the key of the node to retrieve
     * @return the node at the specified key, or null if it does not exist
     * @throws ZarrException if the node cannot be opened
     * @throws IOException   if there is an error accessing the storage
     */
    @Nullable
    public Node get(String[] key) throws ZarrException, IOException {
        StoreHandle keyHandle = storeHandle.resolve(key);
        try {
            return Node.open(keyHandle);
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    /**
     * Creates a new subgroup with the provided metadata at the specified key.
     *
     * @param key           the key of the new Zarr group within the current group
     * @param groupMetadata the metadata of the Zarr group
     * @throws IOException if the metadata cannot be serialized
     */
    public Group createGroup(String key, GroupMetadata groupMetadata) throws IOException, ZarrException {
        return Group.create(storeHandle.resolve(key), groupMetadata);
    }

    /**
     * Creates a new subgroup with the provided attributes at the specified key.
     *
     * @param key        the key of the new Zarr group within the current group
     * @param attributes attributes of the Zarr group
     * @throws IOException if the metadata cannot be serialized
     */
    public Group createGroup(String key, Attributes attributes) throws IOException, ZarrException {
        return Group.create(storeHandle.resolve(key), new GroupMetadata(attributes));
    }

    /**
     * Creates a new subgroup with default metadata at the specified key.
     *
     * @param key the key of the new Zarr group within the current group
     * @return the created subgroup
     * @throws IOException if the metadata cannot be serialized
     */
    public Group createGroup(String key) throws IOException {
        return Group.create(storeHandle.resolve(key), GroupMetadata.defaultValue());
    }

    /**
     * Creates a new array with the provided metadata at the specified key.
     *
     * @param key           the key of the new Zarr array within the current group
     * @param arrayMetadata the metadata of the Zarr array
     * @return the created array
     * @throws IOException   if the metadata cannot be serialized
     * @throws ZarrException if the array cannot be created
     */
    public Array createArray(String key, ArrayMetadata arrayMetadata) throws IOException, ZarrException {
        return Array.create(storeHandle.resolve(key), arrayMetadata);
    }

    /**
     * Creates a new array with the provided metadata builder mapper at the specified key.
     *
     * @param key                        the key of the new Zarr array within the current group
     * @param arrayMetadataBuilderMapper a function building the metadata of the Zarr array
     * @throws IOException if the metadata cannot be serialized
     */
    public Array createArray(String key, Function<ArrayMetadataBuilder, ArrayMetadataBuilder> arrayMetadataBuilderMapper) throws IOException, ZarrException {
        return Array.create(storeHandle.resolve(key), arrayMetadataBuilderMapper, false);
    }

    private Group writeMetadata() throws IOException {
        return writeMetadata(this.metadata);
    }

    private Group writeMetadata(GroupMetadata newGroupMetadata) throws IOException {
        ObjectWriter objectWriter = makeObjectWriter();
        ByteBuffer metadataBytes = ByteBuffer.wrap(objectWriter.writeValueAsBytes(newGroupMetadata));
        storeHandle.resolve(ZARR_JSON).set(metadataBytes);
        this.metadata = newGroupMetadata;
        return this;
    }

    /**
     * Updates the attributes of the group using a mapper function.
     *
     * @param attributeMapper a function that takes the current attributes and returns the updated attributes
     * @return the updated group
     * @throws ZarrException if the new attributes are invalid
     * @throws IOException   if the metadata cannot be serialized
     */
    public Group updateAttributes(Function<Attributes, Attributes> attributeMapper) throws ZarrException, IOException {
        Attributes currentAttributes = metadata.attributes != null ? new Attributes(metadata.attributes) : new Attributes();
        return setAttributes(attributeMapper.apply(currentAttributes));
    }

    /**
     * Sets new attributes for the group, replacing any existing attributes.
     *
     * @param newAttributes the new attributes to set
     * @return the updated group
     * @throws ZarrException if the new attributes are invalid
     * @throws IOException   if the metadata cannot be serialized
     */
    public Group setAttributes(Attributes newAttributes) throws ZarrException, IOException {
        GroupMetadata newGroupMetadata =
                new GroupMetadata(newAttributes, metadata.extraFields())
                        .withConsolidatedMetadata(metadata.consolidatedMetadata);
        return writeMetadata(newGroupMetadata);
    }

    /**
     * Writes the metadata of all descendants of this group into the metadata of this group, in the
     * format of {@code zarr.consolidate_metadata()} in zarr-python.
     * <p>
     * The metadata of each descendant is copied verbatim, keyed by its {@code "/"}-joined path
     * relative to this group. The result is a snapshot, so this has to be called again after changing
     * the hierarchy.
     *
     * @return this group, with the consolidated metadata written
     * @throws IOException                   if the metadata cannot be read or written
     * @throws UnsupportedOperationException if the underlying store does not support listing
     */
    public Group consolidateMetadata() throws IOException {
        if (!(storeHandle.store instanceof Store.ListableStore)) {
            throw new UnsupportedOperationException("The Zarr store in use ("
                    + storeHandle.store.getClass().getSimpleName() + ") doesn't support consolidated"
                    + " metadata, because it cannot be listed.");
        }
        LOGGER.warning("Consolidated metadata is currently not part of the Zarr format 3"
                + " specification. It may not be supported by other zarr implementations and may"
                + " change in the future.");
        Map<String, JsonNode> entries = new LinkedHashMap<>();
        collectDescendantMetadata(new String[0], entries);

        List<String> keys = new ArrayList<>(entries.keySet());
        keys.sort(CONSOLIDATED_KEY_ORDER);
        Map<String, JsonNode> sorted = new LinkedHashMap<>();
        for (String key : keys) {
            sorted.put(key, entries.get(key));
        }
        return writeMetadata(metadata.withConsolidatedMetadata(new ConsolidatedMetadata(sorted)));
    }

    /**
     * Opens the group at a storage location and writes its consolidated metadata. Mirrors
     * {@code zarr.consolidate_metadata()} in zarr-python.
     *
     * @param storeHandle the storage location of the Zarr group
     * @return the group, with the consolidated metadata written
     * @throws IOException                   if the metadata cannot be read or written
     * @throws UnsupportedOperationException if the underlying store does not support listing
     */
    public static Group consolidateMetadata(@Nonnull StoreHandle storeHandle) throws IOException {
        return open(storeHandle).consolidateMetadata();
    }

    /**
     * Opens the group at a storage location and writes its consolidated metadata.
     *
     * @param path the storage location of the Zarr group
     * @return the group, with the consolidated metadata written
     * @throws IOException if the metadata cannot be read or written
     */
    public static Group consolidateMetadata(Path path) throws IOException {
        return consolidateMetadata(new StoreHandle(new FilesystemStore(path)));
    }

    /**
     * Opens the group at a storage location and writes its consolidated metadata.
     *
     * @param path the storage location of the Zarr group
     * @return the group, with the consolidated metadata written
     * @throws IOException if the metadata cannot be read or written
     */
    public static Group consolidateMetadata(String path) throws IOException {
        return consolidateMetadata(Paths.get(path));
    }

    /**
     * Removes the consolidated metadata of this group.
     *
     * @return this group, with the consolidated metadata removed
     * @throws IOException if the metadata cannot be written
     */
    public Group dropConsolidatedMetadata() throws IOException {
        if (metadata.consolidatedMetadata == null) {
            return this;
        }
        return writeMetadata(metadata.withConsolidatedMetadata(null));
    }

    /**
     * Collects the metadata of all nodes below {@code prefix} into {@code out}, keyed by their path
     * relative to this group.
     */
    private void collectDescendantMetadata(String[] prefix, Map<String, JsonNode> out) throws IOException {
        List<String> children;
        try (Stream<String> stream = storeHandle.resolve(prefix).listChildren()) {
            children = stream.filter(name -> !ZARR_JSON.equals(name)).collect(Collectors.toList());
        }
        for (String child : children) {
            String[] key = Utils.concatArrays(prefix, new String[]{child});
            ByteBuffer metadataBytes = storeHandle.resolve(key).resolve(ZARR_JSON).read();
            if (metadataBytes == null) {
                // Not a node itself, but it may still contain nodes further down.
                collectDescendantMetadata(key, out);
                continue;
            }
            JsonNode nodeMetadata = makeObjectMapper().readTree(Utils.toArray(metadataBytes));
            JsonNode nodeTypeNode = nodeMetadata.get("node_type");
            boolean isGroup = nodeTypeNode != null && GroupMetadata.NODE_TYPE.equals(nodeTypeNode.asText());
            if (isGroup) {
                markSubgroupAsConsolidated(nodeMetadata);
            }
            out.put(String.join("/", key), nodeMetadata);
            if (isGroup) {
                collectDescendantMetadata(key, out);
            }
        }
    }

    /**
     * Replaces the consolidated metadata of a subgroup's copy with an empty one, as zarr-python does.
     * Its entries are already part of the consolidated metadata being written.
     */
    private static void markSubgroupAsConsolidated(JsonNode nodeMetadata) {
        if (!(nodeMetadata instanceof ObjectNode)) {
            return;
        }
        ObjectNode metadataObject = (ObjectNode) nodeMetadata;
        ObjectNode nested = metadataObject.objectNode();
        nested.put("kind", ConsolidatedMetadata.KIND_INLINE);
        nested.put("must_understand", false);
        nested.set("metadata", metadataObject.objectNode());
        metadataObject.set("consolidated_metadata", nested);
    }

    @Override
    public String toString() {
        return String.format("<v3.Group {%s}>", storeHandle);
    }

    @Override
    protected Set<String> metadataKeys() {
        return METADATA_KEYS;
    }

    @Override
    public GroupMetadata metadata() {
        return metadata;
    }
}
