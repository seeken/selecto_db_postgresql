# Migrating to PostgreSQL adapter 0.6

This unreleased alpha release accompanies core 0.6 (already selected by the
compose rollout) and SelectoApi 0.3. Install compatible versions together.
The Postgrex requirement remains the supported `~> 0.22.0` series.

`Selecto.configure/3` returns `{:ok, engine}` or `{:error, %Selecto.Error{}}`.
Use `Selecto.configure!/3` when a raising constructor is appropriate. Both
constructors retain exceptions for invalid programmer options. The host owns
and supervises the Postgrex pool; loading a JSON domain with
`Selecto.Domain.load_json/1` neither starts a pool nor executes a query.

All public engine failures share `%Selecto.Error{code, type, details}`. Match
`code` for a refusal identity. Known wire codes are existing atoms; unknown
external codes remain safe strings. Read and write result values and the
canonical API/export boundary retain their existing representation.

`Selecto.rollback(tx, reason)` aborts the callback through this adapter's
`rollback/2` port and waits for Postgrex rollback before returning a typed
error from `Selecto.transaction/3`. An ordinary callback return, including an
error tuple, is a committed value. A failed public engine operation inside
the transaction still forces rollback when ignored. Unexpected callback
raise/throw/exit keeps its original identity after rollback. COMMIT is never
replayed after an uncertain outcome.

Streams borrow their connection during enumeration and release it on early
halt. Failures encountered after stream setup now raise `Selecto.Error`
directly, carrying the same refusal code as an ordinary execute call.
