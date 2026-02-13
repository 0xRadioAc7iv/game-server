BUILD_DIR=bin
BIN_NAME=game_server

.PHONY: build

build:
	go build -o $(BUILD_DIR)/$(BIN_NAME) .

run:
	$(BUILD_DIR)/$(BIN_NAME)