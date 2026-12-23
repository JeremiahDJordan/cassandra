#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Sourced by the test scripts, in the Cassandra directory with DIST_DIR set.
#

# whether `ant resolver-dist-lib` has put the libraries in place and all are still there, as in a tree that was built
# elsewhere and copied here. a build file changed since then may name others
libs_resolved() {
  local -r list="${DIST_DIR}/resolved-libs.txt"
  local file
  [ -s "${list}" ] || return 1
  for file in build.xml .build/*.xml build.properties build.properties.default "${HOME}/.ant/build.properties" ; do
    [ "${file}" -nt "${list}" ] && return 1
  done
  while IFS= read -r file || [ -n "${file}" ] ; do
    [ -s "${file/#build\//${DIST_DIR}/}" ] || return 1
  done < "${list}"
}
