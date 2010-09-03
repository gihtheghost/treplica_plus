/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2010 Gustavo Maciel Dias Vieira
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

package br.unicamp.treplica.paxos.ledger;

/**
 * This class implements the change performed by the
 * <code>generateNextClassicBallotNumber()</code> method to the ledger. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 * @see Ledger#generateNextClassicBallotNumber()
 */
public class GenerateNextClassicBallotNumber implements LedgerChange {
    private static final long serialVersionUID = 5569525282821639961L;

    /* (non-Javadoc)
     * @see LedgerChange#executeOnLedger(Ledger)
     */
    public Object executeOnLedger(Ledger ledger) {
        return ledger.generateNextClassicBallotNumber();
    }

}