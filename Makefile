IMG ?= videotranscode-operator:latest

all: build

build: fmt vet
	go build -o bin/manager main.go

run: manifests generate fmt vet
	go run ./main.go

docker-build:
	docker build -t ${IMG} .

docker-push:
	docker push ${IMG}

deploy: manifests
	kubectl apply -f config/crd/videotranscodes.yaml
	kubectl apply -f config/manager/manager.yaml

undeploy:
	kubectl delete -f config/manager/manager.yaml
	kubectl delete -f config/crd/videotranscodes.yaml

install: manifests
	kubectl apply -f config/crd/videotranscodes.yaml

uninstall:
	kubectl delete -f config/crd/videotranscodes.yaml

fmt:
	go fmt ./...

vet:
	go vet ./...

generate:
	go generate ./...

manifests:
	@echo "Manifests are pre-generated"

.PHONY: all build run docker-build docker-push deploy undeploy install uninstall fmt vet generate manifests
