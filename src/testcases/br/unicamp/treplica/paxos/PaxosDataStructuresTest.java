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
import br.unicamp.treplica.common.TransportId;
import br.unicamp.treplica.common.TestTransportId;

public class PaxosDataStructuresTest extends TestCase {

    protected void setUp() {
    }

    public void testBallotNumberEqualsHashCode() {
        BallotNumber b1 = new BallotNumber(new TestTransportId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestTransportId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestTransportId(2), 23);
        BallotNumber b4 = new BallotNumber(new TestTransportId(1), 23);
        
        assertTrue(b1.equals(b4));
        assertTrue(b4.equals(b1));
        assertTrue(b1.hashCode() == b4.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
        assertFalse(b1.equals(b3));
        assertFalse(b1.hashCode() == b3.hashCode());
    }

    public void testBallotNumberEqualsHashCodeFast() {
        BallotNumber b1 = new BallotNumber(new TestTransportId(1), 23, true);
        BallotNumber b2 = new BallotNumber(new TestTransportId(1), 23, false);
        BallotNumber b3 = new BallotNumber(new TestTransportId(1), 23, true);
        
        assertTrue(b1.equals(b3));
        assertTrue(b1.hashCode() == b3.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
    }
    
    public void testBallotNumberCompareTo() {
        BallotNumber b1 = new BallotNumber(new TestTransportId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestTransportId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestTransportId(2), 23);
        BallotNumber b4 = new BallotNumber(new TestTransportId(1), 23);
        BallotNumber b5 = new BallotNumber(new TestTransportId(3), 7);
        
        assertEquals(0, b1.compareTo(b4));
        assertTrue(b1.compareTo(b2) > 0);
        assertTrue(b2.compareTo(b1) < 0);
        assertTrue(b1.compareTo(b3) < 0);
        assertTrue(b3.compareTo(b1) > 0);
        assertTrue(b1.compareTo(b5) > 0);
        assertTrue(b5.compareTo(b1) < 0);
    }

    public void testBallotNumberCompareToFast() {
        BallotNumber b1 = new BallotNumber(new TestTransportId(1), 23, true);
        BallotNumber b2 = new BallotNumber(new TestTransportId(1), 23, false);
        BallotNumber b3 = new BallotNumber(new TestTransportId(1), 23, true);
        
        assertEquals(0, b1.compareTo(b3));
        assertTrue(b1.compareTo(b2) < 0);
        assertTrue(b2.compareTo(b1) > 0);
    }

    public void testBallotNumberNullArguments() {
        try {
            new BallotNumber(null, 23);
        } catch (NullPointerException e) {
            return;
        }
        fail();
    }
    
    public void testBallotNumberToString() {
        new BallotNumber(new TestTransportId(1), 23, true).toString();
    }

    public void testProposalEqualsHashCode() {
        TransportId pid1 = new TestTransportId(1);
        TransportId pid2 = new TestTransportId(2);
        
        Proposal p1 = new Proposal(pid1, 0, new byte[][] {{5}});
        Proposal p2 = new Proposal(pid1, 1, new byte[][] {{23}});
        Proposal p3 = new Proposal(pid2, 0, new byte[][] {{5}});
        Proposal p4 = new Proposal(pid1, 0, new byte[][] {{23}});
        Proposal p5 = new Proposal(pid1, 0, null);

        assertTrue(p1.equals(p4));
        assertTrue(p4.equals(p1));
        assertTrue(p1.hashCode() == p4.hashCode());
        assertFalse(p1.equals(p2));
        assertFalse(p1.hashCode() == p2.hashCode());
        assertFalse(p1.equals(p3));
        assertFalse(p1.hashCode() == p3.hashCode());
        assertTrue(p1.equals(p5));
        assertTrue(p5.equals(p1));
        assertTrue(p1.hashCode() == p5.hashCode());
    }
    
    public void testProposalNullArguments() {
        try {
            new Proposal(new TestTransportId(1), 0, null);
        } catch (NullPointerException e) {
            fail();
        }
        try {
            new Proposal(null, 0, null);
        } catch (NullPointerException e) {
            return;
        }
        fail();
    }
    
    public void testProposalToString() {
        TransportId pid = new TestTransportId(1);
        
        new Proposal(pid, 0, new byte[][] {{23}}).toString();
        new Proposal(pid, 0, null).toString();
    }

    public void testVoteEqualsHashCode() {
        TransportId pid = new TestTransportId(1);
        BallotNumber b1 = new BallotNumber(pid, 2);
        BallotNumber b2 = new BallotNumber(pid, 3);
        Proposal p1 = new Proposal(pid, 0, new byte[][] {{5}});
        Proposal p2 = new Proposal(pid, 1, new byte[][] {{23}});

        Vote v1 = new Vote(b1, p1);
        Vote v2 = new Vote(b1, p2);
        Vote v3 = new Vote(b2, p1);
        Vote v4 = new Vote(b1, p1);
        Vote v5 = new Vote(b1, null);
        
        assertTrue(v1.equals(v4));
        assertTrue(v4.equals(v1));
        assertTrue(v1.hashCode() == v4.hashCode());
        assertFalse(v1.equals(v2));
        assertFalse(v1.hashCode() == v2.hashCode());
        assertFalse(v1.equals(v3));
        assertFalse(v1.hashCode() == v3.hashCode());
        assertFalse(v1.equals(v5));
        assertFalse(v5.equals(v1));
        assertFalse(v1.hashCode() == v5.hashCode());
    }
    
    public void testVoteNullArguments() {
        try {
            new Vote(new BallotNumber(new TestTransportId(1), 23), null);
        } catch (NullPointerException e) {
            fail();
        }
        try {
            new Vote(null, null);
        } catch (NullPointerException e) {
            return;
        }
        fail();
    }
    
    public void testVoteToString() {
        TransportId pid = new TestTransportId(1);
        
        new Vote(new BallotNumber(pid, 23),
                 new Proposal(pid, 0, new byte[][] {{23}})).toString();
        new Vote(new BallotNumber(pid, 23), null).toString();
    }

    public void testPaxosMessageToString() {
        TransportId pid = new TestTransportId(1);
        BallotNumber b = new BallotNumber(pid, 2);
        Proposal p = new Proposal(pid, 0, new byte[][] {{5}});
        Vote v = new Vote(b, p);
        
        new PaxosMessage(PaxosMessage.ANY, 0, b, v, p).toString();
        new PaxosMessage(PaxosMessage.ANY, 0, b, v, null).toString();
        new PaxosMessage(PaxosMessage.ANY, 0, b, null, null).toString();
        new PaxosMessage(PaxosMessage.ANY, 0, null, null, null).toString();
    }

}
