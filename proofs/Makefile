COQC ?= coqc
COQDEP ?= coqdep
COQCHK ?= coqchk
ifeq ($(shell uname -s),Linux)
CHECKER := ./limit-checker
endif

SOURCES := $(sort $(wildcard spsc/*.v))
OBJECTS := $(SOURCES:.v=.vo)
MODULES := $(patsubst spsc/%.v,Bring.SPSC.%,$(SOURCES))
LOADPATH := -Q spsc Bring.SPSC
ifneq ($(strip $(IRC11)),)
LOADPATH += -Q "$(IRC11)/orc11" orc11 -Q "$(IRC11)/gpfsl" gpfsl -Q "$(IRC11)/gpfsl-examples" gpfsl.examples
endif

.PHONY: all check test-check-context clean
.DELETE_ON_ERROR:

all: $(OBJECTS)

VERIFY_CONTEXT = sh ./check-context $(CHECKER) $(COQCHK) -silent -o

check: all test-check-context
	@$(VERIFY_CONTEXT) $(LOADPATH) $(MODULES)

test-check-context:
	@compile() { $(CHECKER) $(COQC) "$$@"; }; \
	 verify() { $(VERIFY_CONTEXT) "$$@"; }; \
	 . ./tests/check-context.sh

spsc/%.vo: spsc/%.v
	$(CHECKER) $(COQC) $(LOADPATH) "$<"

.coqdeps: $(SOURCES) Makefile
	@set -e; depfile="$@.$$$$.tmp"; trap 'rm -f "$$depfile"' EXIT; \
	  $(CHECKER) $(COQDEP) $(LOADPATH) $(SOURCES) > "$$depfile"; mv "$$depfile" "$@"

ifneq ($(MAKECMDGOALS),clean)
include .coqdeps
endif

clean:
	$(RM) .coqdeps .coqdeps.tmp .coqdeps.*.tmp .lia.cache .nia.cache spsc/*.vo spsc/*.vos spsc/*.vok spsc/*.glob spsc/.*.aux
