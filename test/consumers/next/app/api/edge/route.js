import { exercise } from '../../../lib/exercise.js';

export const runtime = 'edge';
export const dynamic = 'force-dynamic';

export async function GET() {
  return Response.json(await exercise('edge'));
}
