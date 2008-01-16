/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.paxos;

import junit.framework.TestCase;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.TransientLedger;

public class PaxosElectionTest extends TestCase {

    protected void setUp() {
    }

    public void testSingleLeader()
            throws InterruptedException, TreplicaException {
        Secretary s = new Secretary(new TestTransport(), null);
        Client ec = new Client();
        Election e = new Election(s, 10, ec);

        assertNull(e.getLeader());
        Thread.sleep(15);
        e.processTick();
        assertEquals(s.getId(), e.getLeader());
        assertEquals(1, ec.counter);
    }

    public void testElectionPing()
            throws InterruptedException, TreplicaException {
        TestTransport t = new TestTransport();
        Secretary s = new Secretary(t, null);
        Client ec = new Client();
        Election e = new Election(s, 10, ec);

        Thread.sleep(15);
        e.processTick();
        Thread.sleep(15);
        e.processTick();
        s.flush(new TransientLedger(t.getId()));
        Message m = t.popMemory();
        assertEquals(PaxosMessage.LEADER, 
                     ((PaxosMessage) m.getPayload()).getType());
        assertEquals(m.getSender(), e.getLeader());
        assertEquals(1, ec.counter);
    }
    
    public void testNewLeader()
            throws InterruptedException, TreplicaException {
        Secretary s = new Secretary(new TestTransport(), null);
        Client ec = new Client();
        Election e = new Election(s, 10, ec);

        TestProcessId leader = new TestProcessId(15);
        e.processMessage(leader);
        assertEquals(leader, e.getLeader());
        Thread.sleep(15);
        e.processTick();
        assertEquals(s.getId(), e.getLeader());
        e.processMessage(leader);
        assertEquals(leader, e.getLeader());
        assertEquals(3, ec.counter);
    }

    public void testNewFollower()
            throws InterruptedException, TreplicaException {
        Secretary s = new Secretary(new TestTransport(), null);
        Client ec = new Client();
        Election e = new Election(s, 10, ec);

        TestProcessId follower = new TestProcessId(5);
        e.processMessage(follower);
        assertNull(e.getLeader());
        Thread.sleep(15);
        e.processTick();
        e.processMessage(follower);
        assertEquals(s.getId(), e.getLeader());
        assertEquals(1, ec.counter);
    }
    
    public class Client implements ElectionClient {
        public int counter = 0;
        public void leaderChange(ProcessId newLeader) {
            counter++;
        }
    }
}
