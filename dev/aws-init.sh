#!/bin/bash
set -e
awslocal sqs create-queue --queue-name email-metadata   # email-reader -> attachment-reader
awslocal sqs create-queue --queue-name processed-email  # attachment-reader -> downstream
awslocal s3 mb s3://attachments
