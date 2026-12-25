curl http://127.0.0.1:7717/v1/jobs \
  -H 'content-type: application/json' \
  -d '{"queue":"mail","name":"welcome","payload":{"to":"ada@example.com"}}'
