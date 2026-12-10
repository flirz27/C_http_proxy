CC ?= cc
CFLAGS ?= -std=c11 -O2 -g -Wall -Wextra -Wpedantic
CPPFLAGS += -Iheader -Ithird-party

TARGET ?= bin/proxy
BUILD_DIR ?= .build
SOURCES := $(wildcard source/*.c) third-party/picohttpparser.c
OBJECTS := $(patsubst %.c,$(BUILD_DIR)/%.o,$(SOURCES))
DEPS := $(OBJECTS:.o=.d)

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJECTS)
	mkdir -p $(@D)
	$(CC) $(LDFLAGS) $(OBJECTS) -pthread $(LDLIBS) -lrt -o $@

$(BUILD_DIR)/%.o: %.c Makefile
	mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(CFLAGS) -pthread -MMD -MP -c $< -o $@

clean:
	$(RM) -r $(BUILD_DIR)
	$(RM) $(TARGET)

-include $(DEPS)
