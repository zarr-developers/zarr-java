package dev.zarr.zarrjava.store;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.core.Array;
import org.junit.jupiter.api.*;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

class HttpStoreTest extends StoreTest {

    @BeforeEach
    void setupLogging() {
        Logger.getLogger(MockWebServer.class.getName()).setLevel(Level.SEVERE);
    }

    @Override
    StoreHandle storeHandleWithData() {
        return br00109990StoreHandle().resolve("c", "0", "0", "0");
    }

    @Override
    StoreHandle storeHandleWithoutData() {
        return br00109990StoreHandle().resolve("nonexistent", "path", "to", "data");
    }

    @Override
    Store storeWithArrays() {
        return br00109990StoreHandle().store;
    }

    StoreHandle br00109990StoreHandle() {
        HttpStore httpStore = new HttpStore("https://livingobjects.ebi.ac.uk/idr/zarr/v0.5/idr0033A");
        return httpStore.resolve("BR00109990_C2.zarr", "0", "0");
    }

    @Test
    public void testOpen() throws IOException, ZarrException {
        Array array = Array.open(br00109990StoreHandle());
        Assertions.assertArrayEquals(new long[]{5, 1552, 2080}, array.metadata().shape);
    }

    @Test
    public void testCustomParameters() {
        HttpStore httpStore = new HttpStore("https://livingobjects.ebi.ac.uk/idr/zarr/v0.5/idr0033A");
        Assertions.assertTrue(httpStore.resolve("BR00109990_C2.zarr", "0", "0", "c", "0", "0", "0").exists());
        Assertions.assertFalse(httpStore.resolve("nonexistent").exists());
    }

    @Test
    public void testRetryOnTimeout() throws IOException {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
            server.enqueue(new MockResponse().setBody("data").setResponseCode(200));
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            Assertions.assertNotNull(httpStore.get(new String[]{"path"}));
            Assertions.assertEquals(2, server.getRequestCount());
        }
    }

    @Test
    public void testRetryExhausted() throws IOException {
        try (MockWebServer server = new MockWebServer()) {
            for (int i = 0; i < 3; i++) {
                server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
            }
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 2, 10);
            Assertions.assertThrows(StoreException.class, () -> httpStore.get(new String[]{"path"}));
            Assertions.assertEquals(3, server.getRequestCount());
        }
    }

    @Test
    public void testNoRetryOn404() throws IOException {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(404));
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            Assertions.assertNull(httpStore.get(new String[]{"path"}));
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    static final String V3_GROUP = "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":{}}";
    static final String V2_GROUP = "{\"zarr_format\":2}";
    static final String V2_ARRAY = "{\"zarr_format\":2,\"shape\":[2],\"chunks\":[2],\"dtype\":\"<i4\","
            + "\"compressor\":null,\"fill_value\":0,\"order\":\"C\",\"filters\":null}";

    /**
     * Serves the given files under /data.zarr/ and answers everything else with the given status code.
     */
    static MockWebServer serve(Map<String, String> files, int missingCode) throws IOException {
        MockWebServer server = new MockWebServer();
        server.setDispatcher(new Dispatcher() {
            @Nonnull
            @Override
            public MockResponse dispatch(@Nonnull RecordedRequest request) {
                String body = files.get(request.getPath().replaceFirst("^/data\\.zarr/", ""));
                return body == null
                        ? new MockResponse().setResponseCode(missingCode)
                        : new MockResponse().setBody(body);
            }
        });
        server.start();
        return server;
    }

    static StoreHandle dataHandle(MockWebServer server) {
        return new HttpStore(server.url("/").toString(), 1, 3, 10).resolve("data.zarr");
    }

    @Test
    public void testNodeOpenV3ReadsOnce() throws IOException, ZarrException {
        Map<String, String> files = new HashMap<>();
        files.put("zarr.json", V3_GROUP);
        try (MockWebServer server = serve(files, 404)) {
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v3.Group.class,
                    dev.zarr.zarrjava.core.Node.open(dataHandle(server)));
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenV2Array() throws IOException, ZarrException {
        Map<String, String> files = new HashMap<>();
        files.put(".zarray", V2_ARRAY);
        try (MockWebServer server = serve(files, 404)) {
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v2.Array.class,
                    dev.zarr.zarrjava.core.Node.open(dataHandle(server)));
            // zarr.json, .zarray, .zattrs
            Assertions.assertEquals(3, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenV2Group() throws IOException, ZarrException {
        Map<String, String> files = new HashMap<>();
        files.put(".zgroup", V2_GROUP);
        files.put(".zattrs", "{\"foo\":\"bar\"}");
        try (MockWebServer server = serve(files, 404)) {
            dev.zarr.zarrjava.core.Node node = dev.zarr.zarrjava.core.Node.open(dataHandle(server));
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v2.Group.class, node);
            Assertions.assertEquals("bar", ((dev.zarr.zarrjava.v2.Group) node).metadata.attributes.get("foo"));
            // zarr.json, .zarray, .zgroup, .zattrs
            Assertions.assertEquals(4, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenPrefersV3() throws IOException, ZarrException {
        Map<String, String> files = new HashMap<>();
        files.put("zarr.json", V3_GROUP);
        files.put(".zgroup", V2_GROUP);
        try (MockWebServer server = serve(files, 404)) {
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v3.Group.class,
                    dev.zarr.zarrjava.core.Node.open(dataHandle(server)));
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v3.Group.class,
                    dev.zarr.zarrjava.core.Group.open(dataHandle(server)));
        }
    }

    @Test
    public void testCoreArrayAndGroupOpenV2() throws IOException, ZarrException {
        Map<String, String> files = new HashMap<>();
        files.put("a/.zarray", V2_ARRAY);
        files.put("g/.zgroup", V2_GROUP);
        try (MockWebServer server = serve(files, 404)) {
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v2.Array.class,
                    Array.open(dataHandle(server).resolve("a")));
            Assertions.assertInstanceOf(dev.zarr.zarrjava.v2.Group.class,
                    dev.zarr.zarrjava.core.Group.open(dataHandle(server).resolve("g")));
            // zarr.json, .zarray, .zattrs for each
            Assertions.assertEquals(6, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenReportsRefusedAccess() throws IOException {
        try (MockWebServer server = serve(new HashMap<>(), 403)) {
            StoreException e = Assertions.assertThrows(StoreException.class,
                    () -> dev.zarr.zarrjava.core.Node.open(dataHandle(server)));
            Assertions.assertTrue(e.getMessage().contains("403"), e.getMessage());
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenReportsMissingNode() throws IOException {
        try (MockWebServer server = serve(new HashMap<>(), 404)) {
            Assertions.assertThrows(NoSuchFileException.class,
                    () -> dev.zarr.zarrjava.core.Node.open(dataHandle(server)));
            // zarr.json, .zarray, .zgroup
            Assertions.assertEquals(3, server.getRequestCount());
        }
    }

    @Test
    public void testOpenEndedRangeHeader() throws IOException, InterruptedException {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody("data").setResponseCode(206));
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            Assertions.assertNotNull(httpStore.getInputStream(new String[]{"path"}, 0, -1));
            Assertions.assertEquals("bytes=0-", server.takeRequest().getHeader("Range"));
        }
    }

    @Test
    public void testBoundedRangeHeader() throws IOException, InterruptedException {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody("dat").setResponseCode(206));
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            Assertions.assertNotNull(httpStore.getInputStream(new String[]{"path"}, 1, 4));
            Assertions.assertEquals("bytes=1-3", server.takeRequest().getHeader("Range"));
        }
    }

    @Override
    @Test
    @Disabled("List is not supported in HttpStore")
    public void testList() {
    }

    @Override
    @Test
    @Disabled("List is not supported in HttpStore")
    public void testListedItemsExist() {
    }

    @Override
    @Test
    @Disabled("List is not supported in HttpStore")
    public void testListChildren() {
    }

}
