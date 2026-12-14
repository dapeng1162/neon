/*
 * Exercise the actual PG17 backend functions without starting a cluster.
 * Link with the already built PostgreSQL backend objects via xid.mk.
 */
#include "postgres.h"

#include "access/heapxidbase.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "lib/stringinfo.h"
#include "port/pg_bswap.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/memutils.h"
#include "utils/xid8.h"

StaticAssertDecl(sizeof(FormData_pg_class) >= CLASS_TUPLE_SIZE, "pg_class layout");
StaticAssertDecl(sizeof(((Form_pg_class) NULL)->relfrozenxid) == 8, "relfrozenxid");
StaticAssertDecl(sizeof(((Form_pg_database) NULL)->datfrozenxid) == 8, "datfrozenxid");
StaticAssertDecl(sizeof(MultiXactId) == 4, "MultiXactId");
StaticAssertDecl(sizeof(ShortTransactionId) == 4, "short XID");
StaticAssertDecl(sizeof(TransactionId) == 8, "native XID");
StaticAssertDecl(sizeof(((HeapTupleFields *) NULL)->t_xmin) == 4, "heap xmin");
StaticAssertDecl(sizeof(((HeapTupleFields *) NULL)->t_xmax) == 4, "heap xmax");
StaticAssertDecl(sizeof(HeapPageXidData) == 16, "heap XID base and marker");

int __wrap_main(void);

int
__wrap_main(void)
{
	const uint64 ids[] = {
		0, 1, 2, 3, PG_INT32_MAX, PG_UINT32_MAX, UINT64CONST(4294967296),
		UINT64CONST(4294967297), UINT64CONST(4294967298),
		UINT64CONST(9223372036854775808), PG_UINT64_MAX
	};

	MemoryContextInit();
	/* Full IDs with identical low words must never be expanded or narrowed. */
	if (SqlXidAt(FullTransactionIdFromU64(UINT64CONST(4294967300)), 3) != 3 ||
		SqlXidAt(FullTransactionIdFromU64(UINT64CONST(4294967300)),
				 UINT64CONST(4294967299)) != UINT64CONST(4294967299) ||
		SqlXidAt(FullTransactionIdFromU64(UINT64CONST(4294967300)), PG_UINT32_MAX) !=
		PG_UINT32_MAX ||
		SqlXidAt(FullTransactionIdFromU64(UINT64CONST(4294967300)), FrozenTransactionId) !=
		FrozenTransactionId)
		return 5;
	for (int i = 0; i < lengthof(ids); i++)
	{
		char		str[32];
		Datum		xid;
		bytea	   *binary;
		StringInfoData msg;
		uint64		wire = pg_hton64(ids[i]);

		snprintf(str, sizeof(str), UINT64_FORMAT, ids[i]);
		xid = DirectFunctionCall1(xidin, CStringGetDatum(str));
		binary = DatumGetByteaP(DirectFunctionCall1(xidsend, xid));
		if (DatumGetTransactionId(xid) != ids[i] ||
			strcmp(DatumGetCString(DirectFunctionCall1(xidout, xid)), str) != 0 ||
			VARSIZE(binary) != VARHDRSZ + 8 ||
			memcmp(VARDATA(binary), &wire, 8) != 0)
			return 1;
		initReadOnlyStringInfo(&msg, VARDATA(binary), 8);
		if (DirectFunctionCall1(xidrecv, PointerGetDatum(&msg)) != xid ||
			msg.cursor != 8 ||
			DirectFunctionCall1(xid8toxid, FullTransactionIdGetDatum(
								FullTransactionIdFromU64(ids[i]))) != xid)
			return 2;
		for (int j = 0; j < lengthof(ids); j++)
		{
			Datum		other = TransactionIdGetDatum(ids[j]);

			if (DatumGetBool(DirectFunctionCall2(xideq, xid, other)) != (i == j) ||
				DatumGetBool(DirectFunctionCall2(xidneq, xid, other)) != (i != j))
				return 3;
		}
		if (DatumGetBool(DirectFunctionCall2(xideqint4, xid,
											 Int32GetDatum((int32) ids[i]))) !=
			(ids[i] <= PG_UINT32_MAX))
			return 4;
	}
	printf("SQL xid text, network format, casts, equality and catalog widths passed\n");
	return 0;
}
