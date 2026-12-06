# Baseline fixture

The two binary files were written using the unmodified storage and consensus libraries from 498f8174769f9ef256b4be596cffaaa9e0143e93. A temporary driver bootstrapped three native filesystem voters in cluster legacy-fixture, elected voter 1 and committed two legacy append commands. The second payload begins with bytes 00 ff. These files are the committed state of voter 1 after both receipts were observed.

| File | SHA-256 |
| --- | --- |
| manifest.lm | 5c8fe38978f92b15dfe53a5f89097dc72664d1d34a1721bd69f694cfc97ebe42 |
| seg-00000000000000000008-00000000000000000001.lm | 521f8b0df099fc27b237eb8b54d6d5f112466ed7db09bfcbce3f5f771f0e3c08 |
