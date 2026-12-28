# Third-party notices

`kafbus` is released under the MIT license (see [LICENSE](LICENSE)). The module depends on the
following MIT-compatible projects. Their notices are reproduced by reference; the licenses travel
with the source of each dependency.

| Module | Version | License | Used for |
|---|---|---|---|
| `github.com/twmb/franz-go` | v1.22.4 | BSD-3-Clause | Kafka producer/consumer client (`kgo`, `pkg/sasl`) |
| `github.com/twmb/franz-go/pkg/kmsg` | v1.15.2 | BSD-3-Clause | Kafka protocol messages (metadata, offsets, commits) |
| `github.com/twmb/franz-go/pkg/kfake` | build pinned | BSD-3-Clause | in-process Kafka broker for the end-to-end tests |
| `github.com/klauspost/compress` | v1.20.5 | BSD-3-Clause | compression codecs used by the client |
| `github.com/pierrec/lz4/v4` | v4.1.34 | BSD-3-Clause | lz4 codec used by the client |
| `modernc.org/sqlite` | v1.64.0 | BSD-3-Clause (SQLite itself is public domain) | router ledger and `db` action |
| `modernc.org/libc`, `modernc.org/mathutil`, `modernc.org/memory` | v1.80.1, v1.7.1, v1.12.1 | BSD-3-Clause | used by `modernc.org/sqlite` |
| `github.com/remyoudompheng/bigfft` | pinned | BSD-3-Clause | used by `modernc.org/mathutil` |
| `golang.org/x/sys` | v0.49.0 | BSD-3-Clause | used by `modernc.org/sqlite` |
| `github.com/google/uuid` | v1.6.0 | BSD-3-Clause | used by `modernc.org/libc` |
| `github.com/dustin/go-humanize` | v1.1.0 | MIT | used by `modernc.org/libc` |
| `github.com/lib/pq` | v1.12.3 | MIT | PostgreSQL driver of the `db` action |
| `go.yaml.in/yaml/v3` | v3.0.6 | MIT and Apache-2.0 | router rule files |
| `golang.org/x/crypto` | v0.51.0 | BSD-3-Clause | SCRAM/plain SASL support (indirect) |

The standard library is covered by the Go license.

No code was copied into this repository from another project. The BSD-3-Clause text that applies to
the modules above:

```
Redistribution and use in source and binary forms, with or without modification, are permitted
provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this list of conditions
   and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice, this list of conditions
   and the following disclaimer in the documentation and/or other materials provided with the
   distribution.
3. Neither the name of the copyright holder nor the names of its contributors may be used to endorse
   or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER
IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF
THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

Run `go list -m all` and `go mod download` to fetch the exact license files of each module.
