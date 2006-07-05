/*
 * Copyright (C) 2006 Gustavo Maciel Dias Vieira
 * This file is distributed with the same license of prevayler.
 */

package prevaylerexperiments;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Serializable;

import prevalence.PrevalenceLayer;
import prevalence.Transaction;
import prevayler.core.journalling.JournallingPrevalenceLayer;

public class BusinessString implements Serializable {
    
    private static final long serialVersionUID = 3782946917843644510L;
    
    private StringBuffer _string;
    
    public BusinessString() {
        _string = new StringBuffer();
    }

    public String toString() {
        return _string.toString();
    }
    
    public BusinessString append(String string) {
        _string.append(string);
        System.out.println("Appended: " + string + " Current: " + toString());
        return this;
    }
    
    public class AppendTransaction implements Transaction, Serializable {

        private static final long serialVersionUID = 6142763385030539031L;

        private String _appendage;
        
        public AppendTransaction(String appendage) {
            _appendage = appendage;
        }
        
        public void executeOn(Object businessSystem) {
            ((BusinessString) businessSystem).append(_appendage);
        }
        
    }
    
    public static void main(String[] args) throws IOException {
        
        /* Creates the prevalent system */
        TOBroadcastJournal journal = new TOBroadcastJournal("DistString");
        PrevalenceLayer prevayler =
            new JournallingPrevalenceLayer(new BusinessString(), journal);
        BusinessString string = (BusinessString) prevayler.businessSystem();

        /* Main loop */
        BufferedReader terminal =
            new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            System.out.print("> ");
            String command = terminal.readLine();
            if (command == null || command.length() == 0) {
                continue;
            }
            if ("q".equals(command)) {
                System.exit(0);
            } else if ("d".equals(command)) {
                System.out.println(string);
            } else if ('a' == command.charAt(0) && command.length() > 2) {
                Transaction t =
                    string.new AppendTransaction(command.substring(2));
                prevayler.execute(t);
            } 
        }
    }
}
