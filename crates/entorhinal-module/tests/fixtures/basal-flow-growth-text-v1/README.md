# New access in the provider's own words, v1

Two replies of Basal's real `catalog_consumer.check` handler to the same update.
The package, the service and its operations are invented.

- `without-text.json`: the request has no `accepts`, as every caller's today.
- `with-text.json`: the request's `accepts` names `flow.growth_text`. The only
  difference is an optional `text` in entries of `card_facts.*.update.growth`.

`text` comes only with the kinds `op_added`, `op_mutate`, `op_model_spend` and
`delegate_added`. It is the service's name, a colon and the first sentence of the
operation's description in that service's own catalog, unchanged except for
control characters and characters that change the writing direction, which are
removed. For a tool of a plugin it is the plugin's own access line. It has one
line and at most 200 characters; a longer one is cut and ends in an ellipsis
(second entry). The member is absent when the service describes nothing (third
entry) or when each copy chooses its own module.

It is the publisher's wording and may say less than the operation does, so show
the exact `item` beside it.

`SHA256SUMS` covers this README and both replies. The test
`new_operations_carry_their_providers_words_for_a_caller_that_reads_them`
compares them byte for byte.
