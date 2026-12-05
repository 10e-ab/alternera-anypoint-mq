[
  # Phoenix.Component's attr/slot, as Alternera's formatter writes them: the
  # LiveView package is not a direct dependency here, so import_deps cannot
  # bring its formatter settings in.
  locals_without_parens: [attr: 2, attr: 3, slot: 1, slot: 2, slot: 3],
  plugins: [Phoenix.LiveView.HTMLFormatter],
  inputs: ["*.{ex,exs}", "{config,lib,test}/**/*.{heex,ex,exs}"]
]
