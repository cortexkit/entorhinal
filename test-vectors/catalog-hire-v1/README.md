# Catalog hire wire samples

`hire.json` records requests and replies from the served handler on a scratch
store. The fixture fixes the drawn Alfonso id and replaces only the random
review ids with `review-<generated-N>` tokens, consistently across the requests
and replies. The cases cover prepare, id reuse, an id already in use, create
with install, a changed review, expiry, an uncovered publisher, and the
approved hire review's card status.
