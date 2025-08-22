NAME?=annotator
VERSION?=$(shell git describe --tags --always)
REGISTRY?=registry.example.com
PUSH?=1
LOAD?=0

image:
	docker buildx build . \
		--provenance false \
		--tag $(REGISTRY)/${NAME}:${VERSION} \
		--tag $(REGISTRY)/${NAME}:latest \
		--cache-from type=registry,ref=$(REGISTRY)/${NAME}:latest \
		--cache-to type=inline \
		--metadata-file ${NAME}.json \
		--push=$(PUSH) \
		--load=$(LOAD)
	IMAGE="$(REGISTRY)/${NAME}:${VERSION}" \
		yq -i '.spec.template.spec.containers[0].image = strenv(IMAGE)' example-deploy/deployment.yaml
	rm -f ${NAME}.json
