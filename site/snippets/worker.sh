# Take a job. The answer has its id, its payload and a lease.
curl http://127.0.0.1:7717/v1/claim -H 'content-type: application/json' \
  -d '{"queues":["mail"],"worker":"any-language"}'

# Do the work, then say so. An old lease is refused.
curl http://127.0.0.1:7717/v1/jobs/1/complete -H 'content-type: application/json' \
  -d '{"lease":"the lease from the claim","result":"sent"}'
