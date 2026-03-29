package logstorage

import (
	_ "github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"
	_ "github.com/aws/aws-sdk-go-v2/aws"
	_ "github.com/aws/aws-sdk-go-v2/credentials"
	_ "github.com/aws/aws-sdk-go-v2/service/s3"
)
