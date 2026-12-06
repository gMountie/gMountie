// Swizzle: the brand header lockup — mark + wordmark (ember `g` with the
// mount-point underline, ink `Mountie`) — instead of the mark plus a plain
// serif title. The wordmark is live text, not an <img>, so it renders in
// the self-hosted Newsreader and follows the colour mode. Styled via
// .navbar__title.wordmark in custom.css §22.

import React from 'react';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';

export default function NavbarLogo() {
  return (
    <Link to={useBaseUrl('/')} className="navbar__brand" aria-label="gMountie docs home">
      <div className="navbar__logo">
        <img src={useBaseUrl('/img/mark.svg')} alt="" width="26" height="26" />
      </div>
      <b className="navbar__title wordmark" aria-hidden="true">
        <span className="g">g</span>
        <span className="rest">Mountie</span>
      </b>
    </Link>
  );
}
