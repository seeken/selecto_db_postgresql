[
  # Postgrex 0.22 has no public lookup for the loaded TypeInfo's send identity.
  # Types.fetch/2 exposes codecs only, which cannot identify custom UUID codecs.
  {"lib/selecto_db_postgresql/write_parameter.ex", :opaque_match}
]
