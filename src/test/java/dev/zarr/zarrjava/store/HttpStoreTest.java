package dev.zarr.zarrjava.store;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.SocketPolicy;
import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.core.Array;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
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

    @Test
    public void testNodeOpenReportsRefusedAccess() throws IOException {
        try (MockWebServer server = new MockWebServer()) {
            // zarr.json, .zarray and .zgroup are probed, then zarr.json is read. Thus the 4 responses below.
            for (int i = 0; i < 4; i++) {
                server.enqueue(new MockResponse().setResponseCode(403));
            }
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            StoreHandle handle = httpStore.resolve("data.zarr");
            StoreException e = Assertions.assertThrows(StoreException.class,
                    () -> dev.zarr.zarrjava.core.Node.open(handle));
            Assertions.assertTrue(e.getMessage().contains("403"), e.getMessage());
            Assertions.assertEquals(4, server.getRequestCount());
        }
    }

    @Test
    public void testNodeOpenReportsMissingNode() throws IOException {
        try (MockWebServer server = new MockWebServer()) {
            // zarr.json, .zarray and .zgroup are probed, then zarr.json is read. Thus the 4 responses below.
            for (int i = 0; i < 4; i++) {
                server.enqueue(new MockResponse().setResponseCode(404));
            }
            server.start();
            HttpStore httpStore = new HttpStore(server.url("/").toString(), 1, 3, 10);
            StoreHandle handle = httpStore.resolve("data.zarr");
            Assertions.assertThrows(NoSuchFileException.class,
                    () -> dev.zarr.zarrjava.core.Node.open(handle));
            Assertions.assertEquals(4, server.getRequestCount());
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
