###############################################################################
##  OBJECTS                                                                  ##
###############################################################################

TEST_AEROSPIKE = aerospike_test.c
TEST_AEROSPIKE += config_basics.c
TEST_AEROSPIKE += discovery_aws.c
TEST_AEROSPIKE += discovery_aws_stub.c
TEST_AEROSPIKE += discovery_config_file.c
TEST_AEROSPIKE += discovery_contract.c
TEST_AEROSPIKE += discovery_dns.c
TEST_AEROSPIKE += discovery_fake_node.c
TEST_AEROSPIKE += discovery_nodes.c
TEST_AEROSPIKE += discovery_translation.c
TEST_AEROSPIKE += discovery_seed_manager.c
TEST_AEROSPIKE += metrics_basics.c
TEST_AEROSPIKE += tls_setup.c
TEST_AEROSPIKE += tls_node.c
TEST_AEROSPIKE += tls_r17.c
TEST_AEROSPIKE += tls_version.c
TEST_AEROSPIKE += aerospike_batch/*.c
TEST_AEROSPIKE += aerospike_bit/*.c
TEST_AEROSPIKE += aerospike_fips/*.c
TEST_AEROSPIKE += aerospike_index/*.c
TEST_AEROSPIKE += aerospike_geo/*.c
TEST_AEROSPIKE += aerospike_info/*.c
TEST_AEROSPIKE += aerospike_key/*.c
TEST_AEROSPIKE += aerospike_list/*.c
TEST_AEROSPIKE += aerospike_map/*.c
TEST_AEROSPIKE += aerospike_query/*.c
TEST_AEROSPIKE += aerospike_scan/*.c
TEST_AEROSPIKE += aerospike_shm/*.c
TEST_AEROSPIKE += aerospike_string/*.c
TEST_AEROSPIKE += aerospike_udf/*.c
TEST_AEROSPIKE += policy/*.c
TEST_AEROSPIKE += util/*.c
TEST_AEROSPIKE += filter_exp.c
TEST_AEROSPIKE += exp_operate.c
TEST_AEROSPIKE += transaction.c
TEST_AEROSPIKE += transaction_async.c
TEST_AEROSPIKE += vector.c

TEST_SOURCE = $(wildcard $(addprefix $(SOURCE_TEST)/, $(TEST_AEROSPIKE)))

TEST_OBJECT = $(patsubst %.c,%.o,$(subst $(SOURCE_TEST)/,$(TARGET_TEST)/,$(TEST_SOURCE)))

###############################################################################
##  FLAGS                                                                    ##
###############################################################################

TEST_VALGRIND = --tool=memcheck --leak-check=yes --show-reachable=yes --num-callers=20 -v

ifeq ($(EVENT_LIB),sync)
  TEST_VALGRIND += --track-fds=yes
else
  # Async event libraries may keep process/global descriptors open until exit.
  TEST_VALGRIND += --track-fds=no
endif

TEST_CFLAGS = -I$(TARGET_INCL)

TEST_LDFLAGS = $(EXT_LDFLAGS)

ifeq ($(OS),Darwin)
  ifneq ($(wildcard /opt/homebrew/lib),)
    # Mac new homebrew external lib path
    TEST_LDFLAGS += -L/opt/homebrew/lib
  else
    # Mac old homebrew external lib path
    TEST_LDFLAGS += -L/usr/local/lib

    ifeq ($(EVENT_LIB),libevent)
      TEST_LDFLAGS += -L/usr/local/opt/libevent/lib
    endif
  endif

  ifneq ($(wildcard /opt/homebrew/opt/openssl/lib),)
    # Mac new homebrew openssl lib path
    TEST_LDFLAGS += -L/opt/homebrew/opt/openssl/lib
  else
    # Mac old homebrew openssl lib path
    TEST_LDFLAGS += -L/usr/local/opt/openssl/lib
  endif

  LINK_SUFFIX =
else ifeq ($(OS),FreeBSD)
  TEST_LDFLAGS += -L/usr/local/lib
  LINK_SUFFIX = -lrt
else
  TEST_LDFLAGS += -L/usr/local/lib
  LINK_SUFFIX = -lrt -ldl
endif

ifeq ($(EVENT_LIB),libev)
  TEST_LDFLAGS += -lev
endif

ifeq ($(EVENT_LIB),libuv)
  TEST_LDFLAGS += -luv
endif

ifeq ($(EVENT_LIB),libevent)
  TEST_LDFLAGS += -levent_core -levent_pthreads
endif

TEST_LDFLAGS += -lssl -lcrypto -lpthread -lyaml -lm -lz $(LINK_SUFFIX)

# The FIPS suite counts bcrypt calls by wrapping the function every bcrypt path ends in. Only GNU ld
# has --wrap, so only Linux builds count; the suite skips the counts elsewhere.
ifeq ($(OS),Linux)
  TEST_CFLAGS += -DAS_TEST_BCRYPT_WRAP
  TEST_WRAP_LDFLAGS = -Wl,--wrap=_crypt_blowfish_rn
endif

AS_HOST := 127.0.0.1
AS_PORT := 3000
AS_ARGS := -h $(AS_HOST) -p $(AS_PORT)

###############################################################################
##  TARGETS                                                                  ##
###############################################################################

.PHONY: test
test: $(TARGET_TEST)/aerospike_test
	$(TARGET_TEST)/aerospike_test $(AS_ARGS)

.PHONY: test-valgrind
test-valgrind: test-build
	valgrind $(TEST_VALGRIND) $(TARGET_TEST)/aerospike_test $(AS_ARGS) 1>&2 2>client_test-valgrind

.PHONY: test-gdb
test-gdb: test-build
	gdb -ex=r --args $(TARGET_TEST)/aerospike_test $(AS_ARGS)

.PHONY: test-build
test-build: $(TARGET_TEST)/aerospike_test

# The aws-real probe is built against installed headers only, so it has its own recipe: the
# object and executable macros add every INC_PATH entry, including src/include.
.PHONY: aws-real-probe
aws-real-probe: $(TARGET_TEST)/aws_real_probe

# The L1 conformance runner is built against installed headers only, like the aws-real probe.
# conformance-run needs CONFORMANCE_DIR, an aerospike-client-conformance checkout.
.PHONY: conformance
conformance: $(TARGET_TEST)/conformance_runner

CONFORMANCE_REPORT = $(TARGET)/conformance/conformance-report.json

.PHONY: conformance-run
conformance-run: $(TARGET_TEST)/conformance_runner
	@test -n "$(CONFORMANCE_DIR)" || { echo "Set CONFORMANCE_DIR to an aerospike-client-conformance checkout" >&2; exit 2; }
	@mkdir -p $(dir $(CONFORMANCE_REPORT))
	$(TARGET_TEST)/conformance_runner --fixtures $(CONFORMANCE_DIR) \
		--declarations $(SOURCE_TEST)/conformance/c-declared.yaml --report $(CONFORMANCE_REPORT)

# The L5 driver is built against installed headers only, like the conformance runner. Its unit
# tests need no server.
.PHONY: l5-driver
l5-driver: $(TARGET_TEST)/l5_driver

.PHONY: l5-driver-test
l5-driver-test: $(TARGET_TEST)/l5_driver_test
	$(TARGET_TEST)/l5_driver_test

# The U-8 translate guard and latency tests are built against installed headers only, like the L5
# driver tests, and need no server.
.PHONY: discovery-translate-test
discovery-translate-test: $(TARGET_TEST)/discovery_translate_test
	$(TARGET_TEST)/discovery_translate_test

# Client tests for the aerospike-client-conformance topologies, built against installed headers
# only like the L5 driver: l2_run is the l2-proxy L2_RUN, discovery_env the envs/ client. The
# harnesses run them, so neither target does. EVENT_LIB must be the one libaerospike.a was built
# with; make does not rebuild the library when it changes.
.PHONY: l2-run
l2-run: $(TARGET_TEST)/l2_run

.PHONY: discovery-env
discovery-env: $(TARGET_TEST)/discovery_env

.PHONY: test-clean
test-clean:
	@rm -rf $(TARGET_TEST)

$(TARGET_TEST)/%/%.o: CFLAGS = $(TEST_CFLAGS)
$(TARGET_TEST)/%/%.o: LDFLAGS += $(TEST_LDFLAGS)
$(TARGET_TEST)/%/%.o: $(SOURCE_TEST)/%/%.c
	$(object)

$(TARGET_TEST)/%.o: CFLAGS = $(TEST_CFLAGS)
$(TARGET_TEST)/%.o: LDFLAGS += $(TEST_LDFLAGS)
$(TARGET_TEST)/%.o: $(SOURCE_TEST)/%.c
	$(object)

$(TARGET_TEST)/aerospike_test: CFLAGS += $(TEST_CFLAGS)
$(TARGET_TEST)/aerospike_test: $(TEST_OBJECT) $(TARGET_TEST)/test.o $(TARGET_LIB)/libaerospike.a | build prepare
	$(executable) $(TEST_LDFLAGS) $(TEST_WRAP_LDFLAGS)

$(TARGET_TEST)/aws_real_probe: $(SOURCE_TEST)/aws_real/aws_real_probe.c $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -o $@ $< $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

$(TARGET_TEST)/conformance_runner: $(SOURCE_TEST)/conformance/conformance_runner.c $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -o $@ $< $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

$(TARGET_TEST)/l5_driver: $(SOURCE_TEST)/l5_driver/l5_driver.c $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -o $@ $< $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

$(TARGET_TEST)/l5_driver_test: $(SOURCE_TEST)/l5_driver/l5_driver_test.c $(SOURCE_TEST)/l5_driver/l5_driver.c $(SOURCE_TEST)/test.c $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -DL5_DRIVER_NO_MAIN -I$(TARGET_INCL) -I$(SOURCE_TEST) -o $@ $< $(SOURCE_TEST)/test.c $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

$(TARGET_TEST)/discovery_translate_test: $(SOURCE_TEST)/discovery_translate/discovery_translate_test.c $(SOURCE_TEST)/test.c $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -I$(SOURCE_TEST) -o $@ $< $(SOURCE_TEST)/test.c $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

LIVE_SOURCE = $(SOURCE_TEST)/l2_run/live.c $(SOURCE_TEST)/test.c

$(TARGET_TEST)/l2_run: $(SOURCE_TEST)/l2_run/l2_run.c $(LIVE_SOURCE) $(SOURCE_TEST)/l2_run/live.h $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -I$(SOURCE_TEST) -o $@ $< $(LIVE_SOURCE) $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)

$(TARGET_TEST)/discovery_env: $(SOURCE_TEST)/discovery_env/discovery_env.c $(LIVE_SOURCE) $(SOURCE_TEST)/l2_run/live.h $(TARGET_LIB)/libaerospike.a | build prepare
	@mkdir -p $(dir $@)
	$(CC) $(CC_FLAGS) -I$(TARGET_INCL) -I$(SOURCE_TEST) -o $@ $< $(LIVE_SOURCE) $(TARGET_LIB)/libaerospike.a $(TEST_LDFLAGS)
