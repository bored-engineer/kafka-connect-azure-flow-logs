# Licenses of the bundled libraries

The plugin zip contains the libraries in `lib/`, each under its own license. Their license and notice files are here, by Maven group:

- `<group>/<library>/` has the files that the library's jar contains.
- `<group>/` has the files from the project's repository, for libraries whose jars don't contain any.

The build fails if a bundled library has neither.
