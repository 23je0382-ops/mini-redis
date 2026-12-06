CXX      := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -Iinclude
TARGET   := mini-redis

SRCS := src/main.cpp src/resp.cpp src/aof.cpp src/store.cpp src/server.cpp
OBJS := $(patsubst src/%.cpp,build/%.o,$(SRCS))

.PHONY: all run test clean

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $^

build/%.o: src/%.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) -c -o $@ $<

build:
	mkdir -p build

run: $(TARGET)
	./$(TARGET)

test: $(TARGET)
	python3 tests/test_suite.py

clean:
	rm -rf build $(TARGET) appendonly.aof
