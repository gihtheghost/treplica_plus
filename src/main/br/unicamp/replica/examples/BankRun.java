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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Random;

import br.unicamp.replica.TOBroadcastPrevalenceLayer;
import br.unicamp.replica.Transaction;

public class BankRun implements Runnable {
    
    private String _type;
    
    private PositiveBank _branch;
    
    private TOBroadcastPrevalenceLayer _prevayler;
    
    public BankRun(String type) {
        _type = type;
        _prevayler = new TOBroadcastPrevalenceLayer(new PositiveBank(), "BankRun");
        _branch = (PositiveBank) _prevayler.getRoot();
    }
    
    public int getBalance() {
        return _branch.getBalance();
    }
    
    public void run() {
        if ("normal".equals(_type)) {
            normalBank();
        } else if ("ran".equals(_type)) {
            ranBank();
        } else if ("magic".equals(_type)) {
            magicBank();
        }
    }
    
    private void normalBank() {
        BufferedReader terminal =
            new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            System.out.print("> ");
            String command = null;
            try {
                command = terminal.readLine();
            } catch (IOException e) {
                e.printStackTrace();
            }
            if (command == null || command.length() == 0) {
                continue;
            }
            if ("q".equals(command)) {
                System.exit(0);
            } else if ('b' == command.charAt(0)) {
                System.out.println(_branch.getBalance());
            } else if ('d' == command.charAt(0) && command.length() > 2) {
                Transaction t =
                    _branch.new DepositTransaction(
                            Integer.parseInt(command.substring(2)));
                _prevayler.execute(t);
            } else if ('w' == command.charAt(0) && command.length() > 2) {
                Transaction t =
                    _branch.new WithdrawTransaction(
                            Integer.parseInt(command.substring(2)));
                _prevayler.execute(t);
            } 
        }
    }

    private void ranBank() {
        int change = new Random().nextInt(100) + 1;
        System.out.println("My change is: " + change);
        while (true) {
            if (_branch.getBalance() > 100) { // Put while here to see sync vs async
                Transaction t =
                    _branch.new WithdrawTransaction(_branch.getBalance() - change);
                _prevayler.execute(t);
            }
            synchronized (_branch) {
                try {
                    _branch.wait();
                } catch (InterruptedException e) {
                }
            }
        }
    }

    private void magicBank() {
        for (int i = 0; i < 200; i++) {
            Transaction t = _branch.new DepositTransaction(1000);
            _prevayler.execute(t);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
            }
        }
    }

    public static void main(String[] args) {
        if (args.length != 1 || (!"normal".equals(args[0]) &&
                !"ran".equals(args[0]) &&
                !"magic".equals(args[0]) &&
                !"localmagic".equals(args[0]))) {
            System.out.println("Usage: java BankRun normal or");
            System.out.println("       java BankRun ran or");
            System.out.println("       java BankRun magic or");
            System.out.println("       java BankRun localmagic");
            System.exit(0);
        }
        if (!"localmagic".equals(args[0])) {
            new BankRun(args[0]).run();
        } else {
            BankRun ranBank1 = new BankRun("ran");
            BankRun ranBank2 = new BankRun("ran");
            BankRun ranBank3 = new BankRun("ran");
            BankRun magicBank = new BankRun("magic");
            new Thread(ranBank1).start();
            new Thread(ranBank2).start();
            new Thread(ranBank3).start();
            new Thread(magicBank).start();
            
            try {
                Thread.sleep(24000);
            } catch (InterruptedException e) {
            }
            
            System.out.println("Balance ranBank1: " + ranBank1.getBalance());
            System.out.println("Balance ranBank2: " + ranBank2.getBalance());
            System.out.println("Balance ranBank3: " + ranBank3.getBalance());
            System.out.println("Balance magicBank: " + magicBank.getBalance());
        }
    }
}
