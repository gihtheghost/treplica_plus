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
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TransportId;
import br.unicamp.treplica.common.TestTransportId;
import br.unicamp.treplica.common.TestTransport;

public class PaxosElectionTest extends TestCase {

    private TestTransport t;
    private Secretary s;
    private Client ec;
    private Election e;
    
    protected void setUp() {
        t = new TestTransport();
        s = new Secretary(new TestScribe(t.getId()), t, null);
        ec = new Client();
        e = new Election(s, 10, ec);
    }

    public void testSingleLeader()
            throws InterruptedException, TreplicaException {
        assertNull(e.getLeader());
        Thread.sleep(15);
        e.processTick();
        assertEquals(s.getId(), e.getLeader());
        assertEquals(1, ec.counter);
    }

    public void testElectionPing()
            throws InterruptedException, TreplicaException {
        Thread.sleep(15);
        e.processTick();
        Thread.sleep(15);
        e.processTick();
        s.synchronousFlush();
        Message m = t.popMemory();
        assertEquals(PaxosMessage.LEADER, 
                     ((PaxosMessage) m.getPayload()).getType());
        assertEquals(m.getSender(), e.getLeader());
        assertEquals(1, ec.counter);
    }
    
    public void testNewLeader()
            throws InterruptedException, TreplicaException {
        TestTransportId leader = new TestTransportId(15);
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
        TestTransportId follower = new TestTransportId(5);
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
        public void leaderChange(TransportId newLeader) {
            counter++;
        }
    }
}
