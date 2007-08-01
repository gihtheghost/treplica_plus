/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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
import br.unicamp.treplica.common.TestProcessId;

public class PaxosDataStructuresTest extends TestCase {

    protected void setUp() {
    }

    public void testBallotNumberEqualsHashCode() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestProcessId(2), 23);
        BallotNumber b4 = new BallotNumber(new TestProcessId(1), 23);
        
        assertTrue(b1.equals(b4));
        assertTrue(b4.equals(b1));
        assertTrue(b1.hashCode() == b4.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
        assertFalse(b1.equals(b3));
        assertFalse(b1.hashCode() == b3.hashCode());
    }

    public void testBallotNumberEqualsHashCodeFast() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23, true);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 23, false);
        BallotNumber b3 = new BallotNumber(new TestProcessId(1), 23, true);
        
        assertTrue(b1.equals(b3));
        assertTrue(b1.hashCode() == b3.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
    }
    
    public void testBallotNumberCompareTo() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestProcessId(2), 23);
        BallotNumber b4 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b5 = new BallotNumber(new TestProcessId(3), 7);
        
        assertEquals(0, b1.compareTo(b4));
        assertTrue(b1.compareTo(b2) > 0);
        assertTrue(b2.compareTo(b1) < 0);
        assertTrue(b1.compareTo(b3) < 0);
        assertTrue(b3.compareTo(b1) > 0);
        assertTrue(b1.compareTo(b5) > 0);
        assertTrue(b5.compareTo(b1) < 0);
    }

    public void testBallotNumberCompareToFast() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23, true);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 23, false);
        BallotNumber b3 = new BallotNumber(new TestProcessId(1), 23, true);
        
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
        new BallotNumber(new TestProcessId(1), 23, true).toString();
    }

    public void testVoteEqualsHashCode() {
        ProcessId pid = new TestProcessId(1);
        BallotNumber b1 = new BallotNumber(pid, 2);
        BallotNumber b2 = new BallotNumber(pid, 3);
        Proposal p1 = new Proposal(pid, 0, new Integer(5));
        Proposal p2 = new Proposal(pid, 1, new Integer(23));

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
            new Vote(new BallotNumber(new TestProcessId(1), 23), null);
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
        ProcessId pid = new TestProcessId(1);
        
        new Vote(new BallotNumber(pid, 23),
                 new Proposal(pid, 0, new Integer(23))).toString();
        new Vote(new BallotNumber(pid, 23), null).toString();
    }

}
