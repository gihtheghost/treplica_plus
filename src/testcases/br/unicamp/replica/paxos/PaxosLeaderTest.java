/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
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
import br.unicamp.replica.common.TestProcessId;
import br.unicamp.replica.common.TestTransport;

public class PaxosLeaderTest extends TestCase {

    Leader l;
    TestTransport t;
    
    protected void setUp() {
        t = new TestTransport();
        l = new Leader(t, 50);
    }

    public void testSingleLeader() {
        assertEquals(t.getId(), l.getLeader());
    }

    public void testNewLeader() throws InterruptedException {
        TestProcessId leader = new TestProcessId(15);
        l.processMessage(new Integer(23), leader);
        assertEquals(leader, l.getLeader());
        Thread.sleep(150);
        assertEquals(t.getId(), l.getLeader());
    }

    public void testNewFollower() {
        TestProcessId follower = new TestProcessId(5);
        l.processMessage(new Integer(23), follower);
        assertEquals(t.getId(), l.getLeader());
    }
    
    public class Client implements LeaderClient {
        public int counter = 0;
        public void leaderChange(ProcessId newLeader) {
            counter++;
        }
    }
}
