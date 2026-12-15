# Linux, GNU ld. Invoke from the configured PG backend directory with
# make -f Makefile -f /path/to/xid.mk check-sql-xid
xid_test_source := $(dir $(lastword $(MAKEFILE_LIST)))xid.c
csn_test_source := $(dir $(lastword $(MAKEFILE_LIST)))csn_wrap.c
.PHONY: check-sql-xid test-csn-postgres
check-sql-xid: $(OBJS)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(xid_test_source) $(call expand_subsys,$^) \
		$(LDFLAGS) -Wl,--wrap=main $(LIBS) -o test-sql-xid
	./test-sql-xid

# Only this uninstalled binary includes the barrier and fault injection.
test-csn-postgres: $(OBJS) $(csn_test_source)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(csn_test_source) $(call expand_subsys,$(OBJS)) \
		$(LDFLAGS) -Wl,--wrap=CsnCommitTree -Wl,--wrap=CsnLookup $(LIBS) -o $@
