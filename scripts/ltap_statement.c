/* Isolated PG17 streaming-replica SQL entry for the fixed LTAP report. */
#include "postgres.h"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(ltap_statement);

/* Use one monotonic budget for connect, the request and both response reads. */
static void
check_deadline(instr_time start)
{
	instr_time	elapsed;

	CHECK_FOR_INTERRUPTS();
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, start);
	if (INSTR_TIME_GET_MILLISEC(elapsed) >= 20000)
		elog(ERROR, "LTAP report timeout");
}

static void
wait_ready(int fd, int event, instr_time start)
{
	int			flags = WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH;

	for (;;)
	{
		int			rc;

		check_deadline(start);
		rc = WaitLatchOrSocket(MyLatch, flags | event, fd, 20, PG_WAIT_EXTENSION);
		if (rc & WL_LATCH_SET)
			ResetLatch(MyLatch);
		if (rc & event)
			return;
	}
}

static void
connect_report(int fd, struct sockaddr_un *addr, instr_time start)
{
	for (;;)
	{
		check_deadline(start);
		if (connect(fd, (struct sockaddr *) addr, sizeof(*addr)) == 0 ||
			errno == EISCONN)
			return;
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN)
		{
			/* Linux AF_UNIX listen queue full. Polling this unconnected
			 * socket for writability would spin. */
			WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
					  20, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
			continue;
		}
		if (errno == EINPROGRESS || errno == EALREADY)
		{
			int			error;
			socklen_t	size = sizeof(error);

			wait_ready(fd, WL_SOCKET_CONNECTED, start);
			if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) == 0 &&
				error == 0)
				return;
		}
		elog(ERROR, "LTAP report channel unavailable");
	}
}

static void
transfer(int fd, char *buf, size_t len, bool sending, instr_time start)
{
	while (len)
	{
		ssize_t		n;

		check_deadline(start);
		n = sending ? send(fd, buf, len, MSG_NOSIGNAL) : recv(fd, buf, len, 0);
		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
		{
			wait_ready(fd, sending ? WL_SOCKET_WRITEABLE : WL_SOCKET_READABLE,
					   start);
			continue;
		}
		if (n <= 0)
			elog(ERROR, "LTAP report channel interrupted");
		len -= n;
		buf += n;
	}
}

Datum
ltap_statement(PG_FUNCTION_ARGS)
{
	struct sockaddr_un addr = {.sun_family = AF_UNIX};
	text	   *nonce = PG_GETARG_TEXT_PP(0);
	int64		cut = PG_GETARG_INT64(1);
	uint32		request[5];
	char		frame[sizeof(request) + 32];
	text	   *result = NULL;
	int			fd;

	if (!RecoveryInProgress() || XactIsoLevel != XACT_REPEATABLE_READ ||
		!XactReadOnly || GetUserId() != GetSessionUserId() || superuser() ||
		has_bypassrls_privilege(GetUserId()) ||
		VARSIZE_ANY_EXHDR(nonce) != 32 || cut <= 0)
		elog(ERROR, "unsupported LTAP report invocation");

	/* Check access under the caller's active snapshot on every statement. */
	if (SPI_connect() != SPI_OK_CONNECT ||
		SPI_execute("SELECT a.id,a.value,b.id,b.value FROM public.items a,"
					" public.peer b LIMIT 0", true, 0) != SPI_OK_SELECT ||
		SPI_finish() != SPI_OK_FINISH)
		elog(ERROR, "LTAP report authorization failed");

	request[0] = htonl(MyProcPid);
	request[1] = htonl(GetUserId());
	request[2] = htonl(((uint64) cut) >> 32);
	request[3] = htonl((uint32) cut);
	request[4] = htonl(MyProc->vxid.lxid);
	memcpy(frame, request, sizeof(request));
	memcpy(frame + sizeof(request), VARDATA_ANY(nonce), 32);

	if (snprintf(addr.sun_path, sizeof(addr.sun_path), LTAP_DIR "/%d", MyProcPid)
		>= sizeof(addr.sun_path))
		elog(ERROR, "LTAP socket path too long");
	fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
	if (fd < 0)
		elog(ERROR, "LTAP socket failed: %m");
	PG_TRY();
	{
		struct ucred peer;
		socklen_t	size = sizeof(peer);
		uint32		len;
		instr_time	start;

		INSTR_TIME_SET_CURRENT(start);
		connect_report(fd, &addr, start);
		if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &size) != 0 ||
			size != sizeof(peer) || peer.uid != geteuid() || peer.pid != LTAP_PID)
			elog(ERROR, "LTAP report channel unavailable");
		transfer(fd, frame, sizeof(frame), true, start);
		transfer(fd, (char *) &len, sizeof(len), false, start);
		len = ntohl(len);
		if (len == 0 || len > 4 * 1024 * 1024)
			elog(ERROR, "LTAP invalid response length");
		result = palloc(VARHDRSZ + len);
		SET_VARSIZE(result, VARHDRSZ + len);
		transfer(fd, VARDATA(result), len, false, start);
		if (memchr(VARDATA(result), '\0', len) != NULL ||
			!pg_verify_mbstr(PG_UTF8, VARDATA(result), len, true))
			elog(ERROR, "invalid LTAP response text");
	}
	PG_FINALLY();
	{
		close(fd);
	}
	PG_END_TRY();
	PG_RETURN_TEXT_P(result);
}
