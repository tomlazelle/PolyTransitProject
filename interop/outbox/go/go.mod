module github.com/tomlazelle/PolyTransitProject/interop/outbox/go

go 1.26.0

// Test tooling only (cross-SDK outbox interop): built against the checkout, never published.
replace (
	github.com/tomlazelle/PolyTransitProject/go => ../../../go
	github.com/tomlazelle/PolyTransitProject/go/awssnssqs => ../../../go/awssnssqs
	github.com/tomlazelle/PolyTransitProject/go/azureservicebus => ../../../go/azureservicebus
)

require (
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/tomlazelle/PolyTransitProject/go v0.0.0-00010101000000-000000000000
	github.com/tomlazelle/PolyTransitProject/go/awssnssqs v0.0.0-00010101000000-000000000000
	github.com/tomlazelle/PolyTransitProject/go/azureservicebus v0.0.0-00010101000000-000000000000
)

require (
	github.com/Azure/azure-sdk-for-go/sdk/azcore v1.24.1 // indirect
	github.com/Azure/azure-sdk-for-go/sdk/internal v1.13.1 // indirect
	github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus v1.11.0 // indirect
	github.com/Azure/go-amqp v1.7.0 // indirect
	github.com/aws/aws-sdk-go-v2 v1.50.0 // indirect
	github.com/aws/aws-sdk-go-v2/config v1.34.0 // indirect
	github.com/aws/aws-sdk-go-v2/credentials v1.22.0 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.20.14 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.17 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.17 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.17 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.29 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.17 // indirect
	github.com/aws/aws-sdk-go-v2/service/signin v1.16.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/sns v1.50.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/sqs v1.55.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.41.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.46.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.57.0 // indirect
	github.com/aws/smithy-go v1.30.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/rabbitmq/amqp091-go v1.17.0 // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.3 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)
