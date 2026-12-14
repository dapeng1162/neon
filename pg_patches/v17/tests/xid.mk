# Linux, GNU ld. Invoke from the configured PG backend directory with
# make -f Makefile -f /path/to/xid.mk check-sql-xid
xid_test_source := $(dir $(lastword $(MAKEFILE_LIST)))xid.c
.PHONY: check-sql-xid
check-sql-xid: $(OBJS)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(xid_test_source) $(call expand_subsys,$^) \
		$(LDFLAGS) -Wl,--wrap=main $(LIBS) -o test-sql-xid
	./test-sql-xid
