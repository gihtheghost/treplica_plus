/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.replica.paxos;

import junit.framework.TestCase;
import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.common.TestProcessId;
import br.unicamp.replica.common.TestTransport;

public class PaxosElectionTest extends TestCase {

    protected void setUp() {
    }

    public void testSingleLeader()
            throws InterruptedException, ReplicaException {
        TestTransport t = new TestTransport();
        Client lc = new Client();
        Election l = new Election(t, 10, lc);

        assertNull(l.getLeader());
        Thread.sleep(15);
        l.processTick();
        assertEquals(t.getId(), l.getLeader());
        assertEquals(1, lc.counter);
    }

    public void testNewLeader()
            throws InterruptedException, ReplicaException {
        TestTransport t = new TestTransport();
        Client lc = new Client();
        Election l = new Election(t, 10, lc);

        TestProcessId leader = new TestProcessId(15);
        l.processMessage(leader);
        assertEquals(leader, l.getLeader());
        Thread.sleep(15);
        l.processTick();
        assertEquals(t.getId(), l.getLeader());
        l.processMessage(leader);
        assertEquals(leader, l.getLeader());
        assertEquals(3, lc.counter);
    }

    public void testNewFollower()
            throws InterruptedException, ReplicaException {
        TestTransport t = new TestTransport();
        Client lc = new Client();
        Election l = new Election(t, 10, lc);

        TestProcessId follower = new TestProcessId(5);
        l.processMessage(follower);
        assertNull(l.getLeader());
        Thread.sleep(15);
        l.processTick();
        l.processMessage(follower);
        assertEquals(t.getId(), l.getLeader());
        assertEquals(1, lc.counter);
    }
    
    public class Client implements ElectionClient {
        public int counter = 0;
        public void leaderChange(ProcessId newLeader) {
            counter++;
        }
    }
}
