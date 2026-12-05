/* Test-process-only GIO trust configuration for Linux WebKit. Verification,
 * hostname checks and certificate expiry remain enabled. No system store edits.
 * https://docs.gtk.org/gio/method.TlsBackend.set_default_database.html */
#include <gio/gio.h>
#include <stdlib.h>
#include <unistd.h>

__attribute__((constructor)) static void set_test_trust(void) {
    const char *path = getenv("SSE_TEST_CA");
    if (!path) return;
    GError *error = NULL;
    GTlsDatabase *database = g_tls_file_database_new(path, &error);
    GTlsBackend *backend = g_tls_backend_get_default();
    if (!database || !g_tls_backend_supports_tls(backend)) {
        g_printerr("Cannot initialize browser fixture TLS trust\n");
        _exit(78);
    }
    g_tls_backend_set_default_database(backend, database);
    g_object_unref(database);
}
