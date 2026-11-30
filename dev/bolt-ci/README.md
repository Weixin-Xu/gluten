<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Bolt backend CI

The `Bolt backend PR` workflow runs the full matrix for same-repository PRs,
using the PR Gluten source and helpers with the resolved Bolt main commit.
Results appear in PR checks. External forks need their own registered runners.
The `Gluten Bolt Backend (x86)` workflow also supports manual dispatch and
`workflow_call`. Neither workflow enables a daily schedule.

- `compile`: compile native libraries and verify the locally built Bolt Conan package.
- `full`: run native CTest, 12 packaging combinations and 26 Spark/JVM/connector tasks.
  Spark versions are 3.5, 4.0, 4.1 and 4.2; Spark 3.4 is excluded.

Supply the Bolt and Gluten repository names and exact commit SHAs. For this PR,
use the same Gluten revision for the source and helper inputs. The original
Spark driver is provided by `bytedance/bolt` at the workflow's default revision.
The default runner labels select the fork's Linux x86 `bolt-medium` runners.
The workflow uses the existing CI image and Conan service.

Full-mode downstream jobs require the native artifact from the same run.
Each task uploads its logs, source identities, result JSON and test reports.
Missing test evidence or test failures fail the corresponding task;
packaging and compile-only tasks do not claim test execution.

Local helper checks:

```sh
python3 -m unittest discover -s dev/bolt-ci -v
```

Install PyYAML for workflow structure checks. Native and Spark execution require
the Linux CI image and cannot be validated by these helper tests alone.
