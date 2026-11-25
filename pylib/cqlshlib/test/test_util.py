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

from cassandra import InvalidRequest, OperationTimedOut

from .basecase import BaseTestCase
from cqlshlib.util import server_error_message


class TestServerErrorMessage(BaseTestCase):

    def test_server_error(self):
        err = InvalidRequest('Error from server: code=2200 [Invalid query] message="Table \'ks.t\' not found"')
        self.assertEqual("Table 'ks.t' not found", server_error_message(err))

    def test_driver_error(self):
        err = OperationTimedOut(errors={'127.0.0.1:9042': 'Client request timeout'}, last_host='127.0.0.1:9042')
        self.assertEqual(str(err), server_error_message(err))
