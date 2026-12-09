package dev.zarr.zarrjava.v3;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The metadata of all descendants of a group, stored inside that group's own {@code zarr.json} under
 * the {@code consolidated_metadata} key, in the format written by zarr-python.
 * <p>
 * The keys of {@link #metadata} are {@code "/"}-joined paths relative to the group holding it, for
 * example {@code "ocean"} and {@code "ocean/salinity"}. The node metadata is kept as raw JSON, so it
 * is copied verbatim from each node's own {@code zarr.json}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class ConsolidatedMetadata {

    public static final String KIND_INLINE = "inline";

    @Nonnull
    @JsonProperty("kind")
    public final String kind;

    @JsonProperty("must_understand")
    public final boolean mustUnderstand;

    @Nonnull
    @JsonProperty("metadata")
    public final Map<String, JsonNode> metadata;

    @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
    public ConsolidatedMetadata(
            @Nullable @JsonProperty("kind") String kind,
            @Nullable @JsonProperty("must_understand") Boolean mustUnderstand,
            @Nullable @JsonProperty("metadata") Map<String, JsonNode> metadata
    ) {
        this.kind = kind == null ? KIND_INLINE : kind;
        this.mustUnderstand = mustUnderstand != null && mustUnderstand;
        this.metadata = metadata == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
    }

    public ConsolidatedMetadata(@Nonnull Map<String, JsonNode> metadata) {
        this(KIND_INLINE, false, metadata);
    }
}
