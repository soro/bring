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

.PHONY: all check clean
.DELETE_ON_ERROR:

all: $(OBJECTS)

check: all
	@report=$$($(CHECKER) $(COQCHK) -silent -o $(LOADPATH) $(MODULES) 2>&1); status=$$?; \
	  printf '%s\n' "$$report"; \
	  if [ "$$status" -ne 0 ]; then exit "$$status"; fi; \
	  if ! printf '%s\n' "$$report" | grep -Fqx '* Axioms: <none>'; then \
	    echo 'Expected coqchk to report an empty axiom list.' >&2; exit 1; \
	  fi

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
