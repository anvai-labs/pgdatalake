/*-------------------------------------------------------------------------
 *
 * server_symbols.c
 *		The server's hash_create, hash_search and hash_destroy, by name.
 *
 * The managed write state calls the server's hash_create, hash_search and
 * hash_destroy. On macOS the linker binds a module's undefined reference to a
 * library on the link line before it leaves the reference for load-time
 * lookup, and macOS 26's system library exports all three names. The module
 * therefore got the system's functions, which take other arguments, and the
 * backend crashed on its first INSERT into a managed table.
 *
 * A definition in the module comes before any library's export, so defining
 * the three names here keeps every reference in this module on the server's
 * functions. Each definition forwards to the server's own function, taken
 * from the main executable and cached at first use. The definitions are
 * private to the module: nothing outside it can bind to them. Other systems
 * compile none of this and call the server's functions directly.
 *
 * scripts/check_core_symbol_bindings.py fails the lakehouse suite on macOS
 * when a server symbol is bound to a library again; a new collision gets a
 * forward here.
 *
 * PostgreSQL's own modules are linked against the server executable
 * (-bundle_loader). That needs the executable when the module links, and this
 * module's directory is processed before the executable is defined.
 *
 * scripts/check_core_symbol_bindings.py fails the lakehouse suite on macOS
 * when a server symbol is bound to a library again; a new collision gets a
 * forward here.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef __APPLE__
#include <dlfcn.h>

#include "utils/hsearch.h"

/*
 * The server's functions, of the server's declared types, resolved once:
 * this module only runs inside a server that exports them.
 */
static typeof(hash_create) * server_hash_create;
static typeof(hash_search) * server_hash_search;
static typeof(hash_destroy) * server_hash_destroy;

/*
 * A symbol of the main executable, and only of it: the system library is
 * not searched.
 */
static void *
server_symbol(const char *name)
{
	void	   *symbol = dlsym(RTLD_MAIN_ONLY, name);

	/*
	 * Only a server without the symbol gets here, and such a server cannot
	 * run this module's write state at all. hash_destroy is called from the
	 * transaction abort callback, where an ERROR is not allowed to be caught:
	 * the backend would not survive it either way.
	 */
	if (symbol == NULL)
		elog(ERROR, "lakehouse: the server does not export \"%s\"", name);
	return symbol;
}

/*
 * Each definition must match the server's declaration in utils/hsearch.h:
 * the compiler rejects any difference.
 */
__attribute__((visibility("hidden")))
HTAB *
hash_create(const char *tabname, int64 nelem, const HASHCTL *info, int flags)
{
	if (server_hash_create == NULL)
		server_hash_create =
			(typeof(server_hash_create)) server_symbol("hash_create");
	return server_hash_create(tabname, nelem, info, flags);
}

__attribute__((visibility("hidden")))
void *
hash_search(HTAB *hashp, const void *keyPtr, HASHACTION action, bool *foundPtr)
{
	if (server_hash_search == NULL)
		server_hash_search =
			(typeof(server_hash_search)) server_symbol("hash_search");
	return server_hash_search(hashp, keyPtr, action, foundPtr);
}

__attribute__((visibility("hidden")))
void
hash_destroy(HTAB *hashp)
{
	if (server_hash_destroy == NULL)
		server_hash_destroy =
			(typeof(server_hash_destroy)) server_symbol("hash_destroy");
	server_hash_destroy(hashp);
}

#endif							/* __APPLE__ */

/*
 * A translation unit with nothing in it is not valid C on the systems that
 * skip the forwards above.
 */
typedef int lakehouse_server_symbols_file;
