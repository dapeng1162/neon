/* Test-only GNU ld wrapper. Never linked into the installed server. */
#include "postgres.h"

#include <unistd.h>

#include "access/csnlog.h"
#include "utils/guc.h"

extern void __real_CsnCommitTree(TransactionId xid, int n, TransactionId *children,
								 XLogRecPtr end);
extern void __wrap_CsnCommitTree(TransactionId xid, int n, TransactionId *children,
								 XLogRecPtr end);
extern XLogRecPtr __real_CsnLookup(TransactionId xid);
extern XLogRecPtr __wrap_CsnLookup(TransactionId xid);

/* Simulate a missing committed CSN for one XID in one test connection. */
XLogRecPtr
__wrap_CsnLookup(TransactionId xid)
{
	TransactionId target;

	if (application_name &&
		sscanf(application_name, "csn_zero_" UINT64_FORMAT, &target) == 1 &&
		xid == target)
		return InvalidXLogRecPtr;
	return __real_CsnLookup(xid);
}

void
__wrap_CsnCommitTree(TransactionId xid, int n, TransactionId *children, XLogRecPtr end)
{
	/*
	 * Already in a critical section, after CLOG, with no CSN buffer lock.
	 * No allocations, ereport or interrupt handling here.  Bound the wait in
	 * case the test driver exits unexpectedly.
	 */
	if (application_name && strcmp(application_name, "csn_stall") == 0 &&
		rename("test-csn-armed", "test-csn-held") == 0)
	{
		for (int i = 0; i < 6000 && access("test-csn-held", F_OK) == 0; i++)
			pg_usleep(5000L);
	}
	__real_CsnCommitTree(xid, n, children, end);
}
