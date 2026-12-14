export type Case = {
  protocol: 'venus' | 'aave';
  source: 'chain' | 'onchain';
  txHash: `0x${string}`;
  block: number;
  borrower: string;
  debtMarket: string;
  collateralMarket: string;
  actualRepay: string;
  repayAmount: string;
  repayUsd: number;
  eligible: boolean;
  path: `0x${string}`;
  gasPrice: string;
};

export type Protocol = Case['protocol'];
export type Stub = Pick<Case, 'txHash' | 'source'>;
export type CaseRow = Case | Stub;
