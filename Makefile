.PHONY: build test test-verbose test-coverage build-linux-amd64 build-linux-arm64 build-linux-armv7 build-windows-amd64 build-all clean

APP_NAME := tftpclient
BUILD_DIR := build
CMD_DIR := ./cmd/tftpclient

build:
	go build -ldflags="-s -w" -o $(BUILD_DIR)/$(APP_NAME) $(CMD_DIR)

test:
	go test ./...

test-verbose:
	go test -v ./...

test-coverage:
	go test -coverprofile=$(BUILD_DIR)/coverage.out ./...
	go tool cover -html=$(BUILD_DIR)/coverage.out -o $(BUILD_DIR)/coverage.html

build-linux-amd64:
	GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o $(BUILD_DIR)/$(APP_NAME)-linux-amd64 $(CMD_DIR)

build-linux-arm64:
	GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" -o $(BUILD_DIR)/$(APP_NAME)-linux-arm64 $(CMD_DIR)

build-linux-armv7:
	GOOS=linux GOARCH=arm GOARM=7 go build -ldflags="-s -w" -o $(BUILD_DIR)/$(APP_NAME)-linux-armv7 $(CMD_DIR)

build-windows-amd64:
	GOOS=windows GOARCH=amd64 go build -ldflags="-s -w" -o $(BUILD_DIR)/$(APP_NAME)-windows-amd64.exe $(CMD_DIR)

build-all: build-linux-amd64 build-linux-arm64 build-linux-armv7 build-windows-amd64

clean:
	rm -rf $(BUILD_DIR)
