# Third-party notices

mkq vendors source files from external projects. The original licenses are
preserved below.

## BullMQ (Lua scripts)

mkq vendors Lua scripts from [BullMQ](https://github.com/taskforcesh/bullmq)
verbatim under `internal/lua/scripts/` (the top level and `includes/`).
`internal/lua/scripts/mkq/` holds mkq's own scripts, which are not from
BullMQ. `internal/lua/testdata/bullmq/` holds verbatim copies of BullMQ
scripts that only the tests run. The pinned upstream commit is recorded
in `internal/lua/scripts/UPSTREAM.md`.

License: MIT.

```
MIT License

Copyright (c) 2018 BullForce Labs AB and contributors.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
