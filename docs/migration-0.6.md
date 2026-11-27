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
`code` for a refusal identity. `Selecto.Error.known_codes/0` lists the finite
Selecto-owned atom codes; external driver conditions such as
`"serialization_failure"` remain safe strings. Read and write result values and the
canonical API/export boundary retain their existing representation.

`Selecto.rollback(tx, reason)` aborts the callback through this adapter's
`rollback/2` port and waits for Postgrex rollback before returning a typed
error from `Selecto.transaction/3`. An ordinary callback return, including an
error tuple, is a committed value. A failed public operation on that
transaction engine still forces rollback when ignored; failed nested
transactions also mark their parent. Failures on unrelated engines and
configuration refusals do not mark the transaction. Unexpected callback
raise/throw/exit keeps its original identity after rollback. COMMIT is never
replayed after an uncertain outcome.

Transactions support ordinary Postgrex connections, Selecto-managed pool
references (including `pool: true` engines) and Ecto repositories. Ecto-backed
transactions use the repository's transaction and rollback functions.
`Selecto.rollback(tx)` supplies a default `:rollback` reason. Host reasons other
than `Selecto.Error` retain their original term in the returned native error's
`details.reason`, with code `:rolled_back` and type `:transaction_rollback`.
Transaction reads bypass the shared result cache even with `cache: true`.

Streams borrow their connection during enumeration and release it on early
halt. Failures encountered after stream setup now raise `Selecto.Error`
directly, carrying the same refusal code as an ordinary execute call.
