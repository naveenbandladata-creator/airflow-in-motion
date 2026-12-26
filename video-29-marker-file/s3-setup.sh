#!/bin/sh
# makes the key file for the storage from our .env, then starts the storage
printf '{"identities":[{"name":"ipl","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","Write","List"]}]}' "$S3_KEY" "$S3_SECRET" > /tmp/s3.json
exec weed server -dir=/data -s3 -s3.config=/tmp/s3.json -volume.max=20 -master.volumeSizeLimitMB=256
