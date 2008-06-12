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

package br.unicamp.treplica;

import java.io.*;

import br.unicamp.treplica.common.ChangeLogTest;
import br.unicamp.treplica.common.UDPTransportTest;
import br.unicamp.treplica.paxos.PaxosAcceptorTest;
import br.unicamp.treplica.paxos.PaxosCoordinatorTest;
import br.unicamp.treplica.paxos.PaxosDataStructuresTest;
import br.unicamp.treplica.paxos.PaxosElectionTest;
import br.unicamp.treplica.paxos.PaxosLearnerTest;
import br.unicamp.treplica.paxos.PaxosPersistentQueueTest;
import br.unicamp.treplica.paxos.PaxosSecretaryTest;
import br.unicamp.treplica.paxos.PaxosDiskScribeTest;
import br.unicamp.treplica.paxos.ledger.PaxosLedgerTest;
import br.unicamp.treplica.paxos.ledger.PaxosLoggingLedgerTest;
import junit.framework.Test;
import junit.framework.TestCase;
import junit.framework.TestSuite;

/**
 * This class is the root of Treplica test suite. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class TreplicaTestSuite extends TestCase {

    /**
     * Makes the test suite. <p>
     *
     * @return the suite.
     **/
    public static Test suite() {
        TestSuite suite = new TestSuite("Treplica Test Suite");
	System.out.println("UDPTransportTest initiated");
        suite.addTest(new TestSuite(UDPTransportTest.class));
	System.out.println("UDPTransportTest concluded");
        suite.addTest(new TestSuite(ChangeLogTest.class));
	System.out.println("ChangeLogTest concluded");
        suite.addTest(new TestSuite(PaxosDataStructuresTest.class));
	System.out.println("PaxosDataStructuresTest concluded");
        suite.addTest(new TestSuite(PaxosElectionTest.class));
	System.out.println("PaxosElectionTest concluded");
        suite.addTest(new TestSuite(PaxosLedgerTest.class));
	System.out.println("PaxosLedgerTest concluded");
        suite.addTest(new TestSuite(PaxosLoggingLedgerTest.class));
	System.out.println("PaxosLoggingLedgerTest concluded");
        suite.addTest(new TestSuite(PaxosDiskScribeTest.class));
	System.out.println("PaxosDiskScribeTest concluded");
        suite.addTest(new TestSuite(PaxosSecretaryTest.class));
	System.out.println("PaxosSecretaryTest concluded");
        suite.addTest(new TestSuite(PaxosCoordinatorTest.class));
	System.out.println("PaxosCoordinatorTest concluded");
        suite.addTest(new TestSuite(PaxosAcceptorTest.class));
	System.out.println("PaxosAcceptorTest concluded");
        suite.addTest(new TestSuite(PaxosLearnerTest.class));
	System.out.println("PaxosLearnerTest concluded");
        suite.addTest(new TestSuite(PaxosPersistentQueueTest.class));
	System.out.println("PaxosPersistentQueueTest concluded");
        return suite;
    }
}
