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

package br.unicamp.replica.examples;

import java.io.Serializable;

import br.unicamp.replica.Transaction;

public class PositiveBank implements Serializable {
    
    private static final long serialVersionUID = 1855888504826200733L;

    private int _balance;
    
    public PositiveBank() {
        _balance = 0;
    }

    public int getBalance() {
        return _balance;
    }
    
    public void deposit(int amount) {
        if (amount >= 0) {
            _balance += amount;
            System.out.println("Deposited: " + amount + " Balance: " + _balance);
            synchronized (this) {
                    notifyAll();
            }

        } else {
            throw new NoYouDontException("Failed deposit: " + amount);
        }
    }
    
    public void withdraw(int amount) {
        if (amount >= 0 && _balance - amount >= 0) {
            _balance -= amount;
            System.out.println("Withdrawn: " + amount + " Balance: " + _balance);
        } else {
            throw new NoYouDontException("Failed withdraw: " + amount);
        }
    }

    public class NoYouDontException extends RuntimeException {
        private static final long serialVersionUID = -7981519790371392230L;
        public NoYouDontException(String description) {
            super(description);
        }
    }

    protected abstract class BankTransaction implements Transaction, Serializable {

        protected int _amount;
        
        public BankTransaction(int amount) {
            _amount = amount;
        }
        
        public void executeOn(Object root) {
            executeOnBank((PositiveBank) root);
        }

        protected abstract void executeOnBank(PositiveBank bank)
                throws NoYouDontException;
    }

    
    public class DepositTransaction extends BankTransaction {
        private static final long serialVersionUID = -1043125873647840011L;

        public DepositTransaction(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.deposit(_amount);
        }
    }

    public class WithdrawTransaction extends BankTransaction {
        private static final long serialVersionUID = -1457861497463047072L;

        public WithdrawTransaction(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.withdraw(_amount);
        }
    }
}
