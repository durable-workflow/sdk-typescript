// A server component: the root entry runs while the page prerenders.
import { decodePayload, encodePayload } from '@durable-workflow/sdk';

import { Panel } from './panel.jsx';

export default function Page() {
  const value = decodePayload(encodePayload({ rendered: 'on the server' }));
  return (
    <main>
      <p id="server">{value.rendered}</p>
      <Panel />
    </main>
  );
}
